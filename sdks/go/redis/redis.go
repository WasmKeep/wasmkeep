// Package redis is Redis and Valkey through a binding the app declares (ADR
// 0032): one command ([Command]), several in one round trip ([Pipeline]), or
// several run together as `MULTI` ... `EXEC` ([Atomic]), on a connection the
// node keeps in a pool. The app names the binding (`[connections.cache]` with
// `kind = "redis"` in `wasmkeep.toml`); the node holds the URL and its password,
// and never hands them over.
//
//	// A write keyed by the caller's request: run again after an unknown
//	// outcome, it lands once.
//	_, err := redis.Command("cache", "SET", "session:"+id, token, "NX", "EX", 3600)
//	reply, err := redis.Command("cache", "HGET", "user:1", "name")
//	name, ok := redis.Text(reply)
//
//	replies, err := redis.Atomic("cache", redis.Cmd("INCR", "visits"), redis.Cmd("EXPIRE", "visits", 60))
//
// What an error means ([*Error]): SafeToRetry when nothing of the call reached
// the server (Unavailable); UnknownOutcome when what it changes may have
// happened (Timeout, UnknownOutcome, TooLarge, and Server only for scripts and
// functions). The host never sends a command twice: a retry is the caller's,
// and a write retried after an unknown outcome must be keyed (`SET key value
// NX`).
//
// A component that does not use this package imports no
// `wasmkeep:connect/redis`. One that does is deployed only once every node of
// the app carries the Redis connector.
package redis

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Kind is why a call failed.
type Kind string

const (
	// Server: the server answered an error to [Command] (`WRONGTYPE ...`): a
	// plain command did not run; a script or a function may have written.
	Server Kind = "server"
	// NotAllowed: the binding does not exist, is not a Redis binding, this
	// class is not listed, it has no URL, or the command was refused before
	// anything was sent (a blocking command, one that changes the connection).
	// In [Atomic], the server refused the block or a command while queueing:
	// none of it ran.
	NotAllowed Kind = "not-allowed"
	// Unavailable: nothing of the call ran: safe to retry.
	Unavailable Kind = "unavailable"
	// Timeout: the deadline passed after the call was sent: an unknown
	// outcome.
	Timeout Kind = "timeout"
	// UnknownOutcome: the connection broke once a byte may have left. In
	// [Atomic], the block ran whole or not at all.
	UnknownOutcome Kind = "unknown-outcome"
	// TooLarge: the request or the answer passed a limit. A request over a
	// limit is not sent; an answer over a limit is read after the commands ran:
	// only the replies are lost.
	TooLarge Kind = "too-large"
)

// Error is a failed call. Match a kind with errors.Is and the sentinels
// ([ErrTimeout], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is the host's text; for Server, as a [ReplyError] says.
	Detail string
	// UnknownOutcome: what the call changes may have happened. Run it again
	// only if it is keyed.
	UnknownOutcome bool
}

// The sentinels, one per kind: errors.Is(err, redis.ErrTimeout) holds for any
// *Error of that kind.
var (
	ErrServer         = &Error{Kind: Server}
	ErrNotAllowed     = &Error{Kind: NotAllowed}
	ErrUnavailable    = &Error{Kind: Unavailable}
	ErrTimeout        = &Error{Kind: Timeout}
	ErrUnknownOutcome = &Error{Kind: UnknownOutcome}
	ErrTooLarge       = &Error{Kind: TooLarge}
)

// SafeToRetry: nothing of the call reached the server (Unavailable), so
// running it again cannot run it twice.
func (e *Error) SafeToRetry() bool { return e.Kind == Unavailable }

// Is matches any *Error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

func (e *Error) Error() string {
	switch e.Kind {
	case NotAllowed:
		return "not allowed: " + e.Detail
	case Timeout:
		return "timeout: the call may have run"
	case UnknownOutcome:
		return "unknown outcome: " + e.Detail
	case TooLarge:
		return "too large: the commands may have run"
	}
	return string(e.Kind) + ": " + e.Detail
}

func connectError(kind Kind, detail string) *Error {
	return &Error{Kind: kind, Detail: detail, UnknownOutcome: kind == Timeout || kind == UnknownOutcome || kind == TooLarge}
}

// serverError is the server's error to the command called name.
func serverError(name, detail string) *Error {
	script := false
	switch strings.ToUpper(name) {
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		script = true
	}
	return &Error{Kind: Server, Detail: detail, UnknownOutcome: script}
}

// A reply is nil (a key that does not exist), a [Status], an int64, a float64
// or a bool (RESP3's, for a later release), a []byte (a bulk string, as the
// server stored it), a []any (an array), a [Map], or a [ReplyError].

// Status is a simple string: `OK`, `PONG`.
type Status string

// Map is key and value pairs, in the server's order.
type Map [][2]any

// ReplyError is an error in the place of a reply: what one command of a
// [Pipeline] or an [Atomic] answered, or an item of a script's table. Its text
// is the server's first word (when it is 1 to 16 letters `A-Z`, else `ERR`) and
// the node's own text: match on the first word, never on the rest.
type ReplyError string

func (e ReplyError) Error() string { return string(e) }

// Text is a bulk or a simple string as text; false for any other reply, or
// bytes that are not UTF-8.
func Text(reply any) (string, bool) {
	switch v := reply.(type) {
	case Status:
		return string(v), true
	case []byte:
		return string(v), utf8.Valid(v)
	}
	return "", false
}

// node is one node of a reply: a value, or a container and how many values
// follow for it.
type node struct {
	value    any
	children int
	pairs    bool
}

// tree is the tree of a reply's nodes. A list cut short reads as far as it
// goes. Iterative, so a deeply nested reply cannot exhaust the stack.
func tree(nodes []node) any {
	type open struct {
		items []any
		left  int
		pairs bool
	}
	var stack []open
	for i, n := range nodes {
		var v any = n.value
		if n.children > 0 && i+1 < len(nodes) {
			stack = append(stack, open{left: n.children, pairs: n.pairs})
			continue
		}
		if n.children >= 0 {
			v = closed(nil, n.pairs)
		}
		// Place v, closing every container it fills, or all at the end.
		for len(stack) > 0 {
			top := &stack[len(stack)-1]
			top.items = append(top.items, v)
			top.left--
			if top.left > 0 && i+1 < len(nodes) {
				break
			}
			v = closed(top.items, top.pairs)
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 0 {
			return v
		}
	}
	return nil
}

func closed(items []any, pairs bool) any {
	if !pairs {
		return append([]any{}, items...)
	}
	out := Map{}
	for i := 0; i < len(items); i += 2 {
		pair := [2]any{items[i], nil}
		if i+1 < len(items) {
			pair[1] = items[i+1]
		}
		out = append(out, pair)
	}
	return out
}

// Options bounds a call.
type Options struct {
	// Timeout is 2 s by default (0), never past the event's deadline.
	Timeout time.Duration
}

func (o Options) ms() uint32 {
	ms := (o.Timeout + time.Millisecond - 1) / time.Millisecond
	return uint32(min(max(ms, 0), math.MaxUint32))
}

func wireArg(a any) ([]byte, error) {
	switch v := a.(type) {
	case string:
		return []byte(v), nil
	case []byte:
		return v, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return []byte(fmt.Sprint(v)), nil
	case float64:
		return []byte(strconv.FormatFloat(v, 'g', -1, 64)), nil
	case float32:
		return []byte(strconv.FormatFloat(float64(v), 'g', -1, 32)), nil
	}
	return nil, fmt.Errorf("redis: not a command argument: %T", a)
}

func wireCommand(args []any) ([][]byte, error) {
	out := make([][]byte, 0, len(args))
	for _, a := range args {
		b, err := wireArg(a)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, nil
}

// Command runs one command, its name first: "SET", "k", "v", "NX". An argument
// is a string, a []byte, an integer or a float (sent as its text). The error
// is an [*Error] (Server when the server answered an error).
func Command(binding string, args ...any) (any, error) {
	return CommandWith(Options{}, binding, args...)
}

// CommandWith is [Command] with options.
func CommandWith(o Options, binding string, args ...any) (any, error) {
	wire, err := wireCommand(args)
	if err != nil {
		return nil, err
	}
	return hostCommand(o.ms(), binding, wire)
}

// Cmd is a command of a [Pipeline] or an [Atomic], its name first.
func Cmd(args ...any) []any { return args }

func several(f func(uint32, string, [][][]byte) ([]any, error), o Options, binding string, commands [][]any) ([]any, error) {
	wire := make([][][]byte, 0, len(commands))
	for _, c := range commands {
		w, err := wireCommand(c)
		if err != nil {
			return nil, err
		}
		wire = append(wire, w)
	}
	return f(o.ms(), binding, wire)
}

// Pipeline runs several commands in one round trip, in order, not atomic:
// another client's command can run between two of them. One reply each, or the
// server's error as a [ReplyError]. A refused command refuses the whole call
// before anything is sent. At most 100 commands. The error is an [*Error].
func Pipeline(binding string, commands ...[]any) ([]any, error) {
	return PipelineWith(Options{}, binding, commands...)
}

// PipelineWith is [Pipeline] with options.
func PipelineWith(o Options, binding string, commands ...[]any) ([]any, error) {
	return several(hostPipeline, o, binding, commands)
}

// Atomic runs several commands as `MULTI` ... `EXEC`: together, with no other
// client's command between them. One reply each, or the server's error as a
// [ReplyError]. As in Redis, a command that fails at run time does not undo the
// others; one refused while queueing runs none of them (NotAllowed). At most
// 100 commands. The error is an [*Error].
func Atomic(binding string, commands ...[]any) ([]any, error) {
	return AtomicWith(Options{}, binding, commands...)
}

// AtomicWith is [Atomic] with options.
func AtomicWith(o Options, binding string, commands ...[]any) ([]any, error) {
	return several(hostAtomic, o, binding, commands)
}

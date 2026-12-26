// Package room is the client of a big room (ADR 0040): one ordered stream for
// more sockets than one actor holds. The room, its pusher, edges, relays and
// directory are classes in Rust or TypeScript ([hot actors]); this package
// publishes into a room and reads its history through the app's [call.Caller].
//
//	lobby := room.New("room/lobby", wasmkeep.Caller)
//	// Keyed by the caller's request: published again after a failure, it is
//	// kept once.
//	at, err := lobby.Publish(room.Publish{Body: "hello", ID: key})
//
//	page, err := lobby.History(room.HistoryOptions{After: &at[0]})
//
// A browser joins through a front, which hands its WebSocket to the edge that has
// the client:
//
//	if req.IsWebSocket() {
//		// Authorize the client first.
//		edge, err := lobby.WithActors(wasmkeep.Actors).Join("directory/bg:lobby", client, nil)
//		if err != nil {
//			return wasmkeep.Text(503, err.Error()+"\n")
//		}
//		return wasmkeep.HandOff(edge.Class, edge.Name, edge.Path)
//	}
//
// [hot actors]: https://github.com/WasmKeep/wasmkeep/blob/main/docs/designing-for-hot-actors.md
package room

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	dir "github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	prefix = "/wasmkeep-room/v1/"
	poke   = "/wasmkeep-pusher/v1/poke"

	disconnect = "/wasmkeep-pusher/v1/disconnect"
)

// Position is a place in the ordered stream: its epoch and its number.
type Position struct {
	E uint64
	N uint64
}

// Epoch is an epoch and the number before its first.
type Epoch struct {
	E    uint64
	Base uint64
}

// Publish is a message to publish: at most 64 KiB, and an ID of at most 64
// bytes ("": none). A room that still holds a message with this ID keeps that
// one, and answers its position.
type Publish struct {
	Body string
	ID   string
}

// Message is a message of the room; At is when it was published (ms since the
// Unix epoch), and ID is "" without one.
type Message struct {
	Position Position
	At       uint64
	ID       string
	Body     string
}

// History is a page of the room's messages.
type History struct {
	// Head is the room's last position.
	Head Position
	// Lost: numbers of the reader's epoch above Base were lost.
	Lost *Epoch
	// Reset: the room no longer holds all that came after the reader's
	// position: the page starts here, at the oldest it holds.
	Reset *Position
	// More: there is more after this page.
	More     bool
	Messages []Message
}

// Error is the room's refusal (Status: 400 an invalid request, 503 it could
// not), or an answer this SDK cannot read (0); or, with a Reason, a [Client.Join]
// that cannot be made. A call that got no answer is a [*call.Error].
type Error struct {
	Status uint16
	Reason string
}

func (e *Error) Error() string {
	if e.Reason != "" {
		return e.Reason
	}
	if e.Status == 0 {
		return "invalid room protocol"
	}
	return "room answered " + strconv.Itoa(int(e.Status))
}

// reader reads fields in order; the first one that is not there, or is too
// large, marks it bad.
type reader struct {
	*wire.Reader
	bad bool
}

func (r *reader) num(most uint64) uint64 {
	v, ok := r.U64()
	if !ok || v > most {
		r.bad = true
	}
	if r.bad {
		return 0
	}
	return v
}

func (r *reader) any() uint64 { return r.num(^uint64(0)) }

func (r *reader) text() string {
	b, ok := r.Bytes()
	if !ok || !utf8.Valid(b) {
		r.bad = true
	}
	return string(b)
}

func (r *reader) position() Position {
	e := r.any()
	return Position{E: e, N: r.any()}
}

func (r *reader) end() error {
	if r.bad || !r.IsEmpty() {
		return &Error{}
	}
	return nil
}

func flag(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func putAfter(after *Position) *wire.Writer {
	w := new(wire.Writer).U64(flag(after != nil))
	if after != nil {
		w.U64(after.E).U64(after.N)
	}
	return w
}

// PusherOf is the pusher of a room address: `room/lobby` has `pusher/lobby`
// (the class swapped, the name kept).
func PusherOf(room string) string {
	if _, name, ok := strings.Cut(room, "/"); ok {
		room = name
	}
	return "pusher/" + room
}

// Client reaches one room. Authorize what you publish first: the room takes it
// as it is. Never call it from an edge or a relay.
type Client struct {
	address string
	pusher  string
	call    call.Caller
	actors  call.Actors
}

// New reaches the room at address (`class/name`) through c.
func New(address string, c call.Caller) *Client {
	return &Client{address: address, pusher: PusherOf(address), call: c, actors: call.OneByOne(c)}
}

// WithPusher names the room's pusher, when it is not [PusherOf] the room.
func (c *Client) WithPusher(pusher string) *Client {
	c.pusher = pusher
	return c
}

// WithActors gives the client what calls several actors at once (in an actor or a
// front, wasmkeep.Actors): [Client.Join] then makes its two calls together, not one
// after the other.
func (c *Client) WithActors(actors call.Actors) *Client {
	c.actors = actors
	return c
}

func (c *Client) do(op string, body []byte) ([]byte, error) {
	status, reply, err := c.call(c.address, "POST", prefix+op, [][2]string{}, body)
	if err != nil {
		return nil, err
	}
	if status != 200 {
		return nil, &Error{Status: status}
	}
	return reply, nil
}

// Disconnected is what [Client.Disconnect] did, as the edges count it.
type Disconnected struct {
	// Closed counts the client's connections that were closed for good (4403).
	Closed uint64
	// Moved counts connections closed because the edge had slept since and no
	// longer knew whose they were (4801). They join again by themselves within
	// 2 s and miss nothing; this client is refused.
	Moved uint64
}

// Disconnect closes every connection that client has to the room, for an app that
// takes its access away. Let the front refuse the client first: a client that is
// closed joins again. For 30 s more the edge refuses it too, for a join that the
// front allowed a moment before; an edge that moves or restarts forgets that, so
// call again after 30 s where it matters. An edge that was not reached is an
// error: ask again.
func (c *Client) Disconnect(client string) (Disconnected, error) {
	if client == "" {
		return Disconnected{}, &Error{Reason: "a client needs a name to be disconnected"}
	}
	status, reply, err := c.call(c.pusher, "POST", disconnect, [][2]string{}, new(wire.Writer).Bytes([]byte(client)).Finish())
	if err != nil {
		return Disconnected{}, err
	}
	switch {
	case status == 200:
		r := &reader{Reader: wire.NewReader(reply)}
		done := Disconnected{Closed: r.any(), Moved: r.any()}
		if err := r.end(); err != nil {
			return Disconnected{}, err
		}
		return done, nil
	case status == 404:
		return Disconnected{}, &Error{status, "the room's pusher is from an SDK before 0.22 and disconnects nobody"}
	case (status == 501 || status == 503) && len(reply) > 0 && utf8.Valid(reply):
		// It says what went wrong, and at which edge.
		return Disconnected{}, &Error{status, string(reply)}
	}
	return Disconnected{}, &Error{status, "pusher answered " + strconv.Itoa(int(status))}
}

// Edge is the actor of a room that has a client, and the path of its WebSocket
// there: what wasmkeep.HandOff takes.
type Edge struct {
	Class, Name, Path string
}

const lookupPath = "/wasmkeep-directory/v1/lookup"

// Join finds the edge of the room that has client (`directory` is the address of
// the room's directory, and after the browser's last position, or nil). Return
// wasmkeep.HandOff of it from a front, to a request that IsWebSocket. Authorize the
// client first, and give it a name. A room that nobody opened before is made on its
// pusher's alarm, so a first join can fail until that ran; the reconnecting client
// tries again.
func (c *Client) Join(directory, client string, after *Position) (Edge, error) {
	if client == "" {
		return Edge{}, errNameless
	}
	lookup := call.Request{
		Address: directory, Method: "POST", Path: lookupPath,
		Body: new(wire.Writer).U64(dir.Point(client)).Finish(),
	}
	// The poke goes to the pusher (ADR 0040, section 13), which creates the group.
	results := c.actors.CallMany([]call.Request{lookup, {Address: c.pusher, Method: "POST", Path: poke}})
	found, err := call.Known(directory)(results[0].Answer, results[0].Err)
	if err == nil && found.Status == 404 {
		found, err = call.Known(directory)(c.actors.Call(lookup))
	}
	if err != nil {
		return Edge{}, err
	}
	if found.Status != 200 {
		reason := "join lookup answered " + strconv.Itoa(int(found.Status))
		return Edge{}, &Error{Status: found.Status, Reason: reason}
	}
	entry, _, err := dir.DecodeLookupReply(found.Body)
	if err != nil {
		return Edge{}, &Error{}
	}
	return EdgeOf(client, entry.Target, after)
}

// An edge takes a client without a name for one that has moved, and it would join
// again for ever.
var errNameless = &Error{Reason: "a client needs a name to join"}

// browserMax is the last whole number that every browser has.
const browserMax = 1<<53 - 1

// EdgeOf is the edge at target (`class/name`) as client is sent to it. For
// [Client.Join].
func EdgeOf(client, target string, after *Position) (Edge, error) {
	if client == "" {
		return Edge{}, errNameless
	}
	class, name, ok := strings.Cut(target, "/")
	if !ok || class == "" {
		return Edge{}, &Error{Reason: "invalid join target"}
	}
	point := strconv.FormatUint(dir.Point(client), 16)
	path := "/?c=" + wire.EncodeName(client) + "&p=" + strings.Repeat("0", 16-len(point)) + point
	if after != nil {
		if after.E > browserMax || after.N > browserMax {
			return Edge{}, &Error{Reason: "invalid browser position"}
		}
		path += "&e=" + strconv.FormatUint(after.E, 10) + "&n=" + strconv.FormatUint(after.N, 10)
	}
	return Edge{Class: class, Name: name, Path: path}, nil
}

// Publish publishes 1 to 64 messages (at most 256 KiB in all), in order and
// together, and answers the position of each. After a failure they may be
// published: only messages with an ID can be published again and be kept once.
func (c *Client) Publish(messages ...Publish) ([]Position, error) {
	w := new(wire.Writer).U64(uint64(len(messages)))
	for _, m := range messages {
		w.U64(flag(m.ID != ""))
		if m.ID != "" {
			w.Bytes([]byte(m.ID))
		}
		w.Bytes([]byte(m.Body))
	}
	body, err := c.do("publish", w.Finish())
	if err != nil {
		return nil, err
	}
	r := &reader{Reader: wire.NewReader(body)}
	var out []Position
	for n := r.num(64); n > 0 && !r.bad; n-- {
		out = append(out, r.position())
	}
	// A 0.6.0 room answers no poke field.
	asked := !r.IsEmpty() && r.num(1) == 1
	if err := r.end(); err != nil {
		return nil, err
	}
	// The pusher went idle and asks for a poke (ADR 0040, section 13). One
	// that fails is ignored: its own alarm (at most 60 s) covers it.
	for try := 0; asked && try < 3; try++ {
		status, _, err := c.call(c.pusher, "POST", poke, [][2]string{}, new(wire.Writer).U64(1).Finish())
		if err == nil && status == 200 {
			break
		}
	}
	return out, nil
}

// HistoryOptions says which messages [Client.History] reads; the zero value,
// none: the room's head alone.
type HistoryOptions struct {
	// After: the messages after this position ({1, 0}: from the first).
	After *Position
	// Last: the last messages, this many (not with After).
	Last *int
	// Limit is the most messages: 1 to 2,000, 2,000 by default (0). A page is
	// also at most 256 KiB.
	Limit int
}

// History is a page of the room's messages.
func (c *Client) History(o HistoryOptions) (History, error) {
	if o.Limit == 0 {
		o.Limit = 2000
	}
	w := putAfter(o.After).U64(uint64(o.Limit)).U64(flag(o.Last != nil))
	if o.Last != nil {
		w.U64(uint64(*o.Last))
	}
	body, err := c.do("history", w.Finish())
	if err != nil {
		return History{}, err
	}
	r := &reader{Reader: wire.NewReader(body)}
	h := History{Head: r.position()}
	if r.num(1) == 1 {
		e := r.any()
		h.Lost = &Epoch{E: e, Base: r.any()}
	}
	if r.num(1) == 1 {
		p := r.position()
		h.Reset = &p
	}
	h.More = r.num(1) == 1
	for n := r.num(2000); n > 0 && !r.bad; n-- {
		m := Message{Position: r.position(), At: r.any()}
		if r.num(1) == 1 {
			m.ID = r.text()
		}
		m.Body = r.text()
		h.Messages = append(h.Messages, m)
	}
	if err := r.end(); err != nil {
		return History{}, err
	}
	return h, nil
}

// HistoryJSON is the page after a position (nil: the head alone) as the JSON
// that `@wasmkeep/sdk/room-client` reads in a browser, to answer unread: the
// room renders it, at most limit messages, 256, and about 64 KiB of bodies.
func (c *Client) HistoryJSON(after *Position, limit int) ([]byte, error) {
	return c.do("history-json", putAfter(after).U64(uint64(limit)).Finish())
}

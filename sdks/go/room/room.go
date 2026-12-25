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
// A browser joins through a front, which is Rust or TypeScript.
//
// [hot actors]: https://github.com/WasmKeep/wasmkeep/blob/main/docs/designing-for-hot-actors.md
package room

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	prefix = "/wasmkeep-room/v1/"
	poke   = "/wasmkeep-pusher/v1/poke"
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
// not), or an answer this SDK cannot read (0). A call that got no answer is a
// [*call.Error].
type Error struct {
	Status uint16
}

func (e *Error) Error() string {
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
}

// New reaches the room at address (`class/name`) through c.
func New(address string, c call.Caller) *Client {
	return &Client{address: address, pusher: PusherOf(address), call: c}
}

// WithPusher names the room's pusher, when it is not [PusherOf] the room.
func (c *Client) WithPusher(pusher string) *Client {
	c.pusher = pusher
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

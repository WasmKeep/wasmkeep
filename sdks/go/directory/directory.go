// Package directory reads a directory map (ADR 0040): the client side.
//
// A directory actor holds a map of the 64-bit points, `[lo, hi)` ranges
// each naming a target actor. The aggregation tree and the sharded map
// route by it: a key's [Point] falls in one entry, and the entry names the
// actor that takes the key. The directory class itself is Rust or
// TypeScript ([languages]); this package reads its map through the app's
// [call.Caller].
//
//	d := directory.New("directory/shard:users", wasmkeep.Caller)
//	entry, version, err := d.Lookup(directory.Point("user:42"))
//
// [languages]: https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md
package directory

import (
	"strconv"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	prefix = "/wasmkeep-directory/v1/"
	// MaxEntries is the most entries a map holds.
	MaxEntries = 4096
	// MaxMeta is the most bytes of an entry's metadata.
	MaxMeta = 1024
)

// Point is the key's point: FNV-1a 64 of its bytes, then a 64-bit
// finalizer, the same in every SDK. Go strings hold any bytes: a string
// key and the same bytes from another SDK have the same point.
func Point(key string) uint64 {
	h := uint64(0xcbf29ce484222325)
	for i := 0; i < len(key); i++ {
		h = (h ^ uint64(key[i])) * 0x100000001b3
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	return h ^ (h >> 33)
}

// Entry is one range of a map: the points from Lo up to Hi (exclusive), or
// to the end of the points (2^64) when Unbounded.
type Entry struct {
	Lo uint64
	Hi uint64
	// Unbounded: the range runs to 2^64 (the map's last entry); Hi is 0.
	Unbounded bool
	// Target is the actor that takes the range (`class/name`).
	Target string
	// Version is the map version that last changed the entry.
	Version uint64
	Meta    []byte
}

// Contains reports whether p falls in the entry's range.
func (e Entry) Contains(p uint64) bool {
	return e.Lo <= p && (e.Unbounded || p < e.Hi)
}

// Map is a directory's map: its version and its entries in lo order, which
// cover every point once.
type Map struct {
	Version uint64
	Entries []Entry
}

// Lookup is the entry p falls in; false if none does (a map that does not
// cover every point, which a decoded map never is).
func (m Map) Lookup(p uint64) (Entry, bool) {
	for _, e := range m.Entries {
		if e.Contains(p) {
			return e, true
		}
	}
	return Entry{}, false
}

// Error is a directory's refusal or an answer this SDK cannot read
// (Status 400).
type Error struct {
	// Status is the directory's status: 400 for an invalid request or
	// reply, 403 not the owner, 404 no map, 409 a version conflict.
	Status uint16
	// Version is the map's current version, for a 409.
	Version uint64
	Message string
}

func (e *Error) Error() string {
	return "directory " + strconv.FormatUint(uint64(e.Status), 10) + ": " + e.Message
}

func invalid() error {
	return &Error{Status: 400, Message: "invalid directory request or reply"}
}

// Client reaches one directory actor. No lookup cache.
type Client struct {
	address string
	call    call.Caller
}

// New reaches the directory actor at address (`class/name`) through c.
func New(address string, c call.Caller) *Client {
	return &Client{address: address, call: c}
}

// Address is the directory's address.
func (c *Client) Address() string { return c.address }

func (c *Client) do(op string, body []byte) ([]byte, error) {
	status, reply, err := c.call(c.address, "POST", prefix+op, [][2]string{}, body)
	if err != nil {
		return nil, err
	}
	if status != 200 {
		e := &Error{Status: status, Message: "directory refused request"}
		if status == 409 {
			v, _ := wire.NewReader(reply).U64()
			e.Version = v
		} else if said := wire.Lossy(reply); said != "" {
			e.Message = said
		}
		return nil, e
	}
	return reply, nil
}

// Entries is the whole map.
func (c *Client) Entries() (Map, error) {
	body, err := c.do("entries", []byte{})
	if err != nil {
		return Map{}, err
	}
	return DecodeMap(body)
}

// Lookup is the entry p falls in, and the map's version.
func (c *Client) Lookup(p uint64) (Entry, uint64, error) {
	body, err := c.do("lookup", new(wire.Writer).U64(p).Finish())
	if err != nil {
		return Entry{}, 0, err
	}
	return DecodeLookupReply(body)
}

// DecodeLookupReply is the entry of a lookup's answer, and the map's version.
func DecodeLookupReply(body []byte) (Entry, uint64, error) {
	r := wire.NewReader(body)
	version, ok := r.U64()
	if !ok {
		return Entry{}, 0, invalid()
	}
	e, err := readEntry(r)
	if err != nil {
		return Entry{}, 0, err
	}
	if !r.IsEmpty() {
		return Entry{}, 0, invalid()
	}
	return e, version, nil
}

func targetOK(target string, meta []byte) bool {
	slash := -1
	for i := 0; i < len(target); i++ {
		if target[i] == '/' {
			slash = i
			break
		}
	}
	if slash < 1 || slash == len(target)-1 || len(target) > 1024 || len(meta) > MaxMeta {
		return false
	}
	for _, r := range target {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

func readEntry(r *wire.Reader) (Entry, error) {
	lo, ok1 := r.U64()
	has, ok2 := r.U64()
	upper, ok3 := r.U64()
	if !ok1 || !ok2 || !ok3 || !((has == 0 && upper == 0) || (has == 1 && upper > lo)) {
		return Entry{}, invalid()
	}
	target, ok4 := r.Bytes()
	version, ok5 := r.U64()
	meta, ok6 := r.Bytes()
	if !ok4 || !ok5 || !ok6 || !utf8.Valid(target) || !targetOK(string(target), meta) {
		return Entry{}, invalid()
	}
	return Entry{Lo: lo, Hi: upper, Unbounded: has == 0, Target: string(target), Version: version, Meta: meta}, nil
}

// DecodeMap reads a map as a directory answers it: its version, then its
// entries, which must cover every point once.
func DecodeMap(body []byte) (Map, error) {
	r := wire.NewReader(body)
	version, ok1 := r.U64()
	count, ok2 := r.U64()
	if !ok1 || !ok2 || count == 0 || count > MaxEntries || version == 0 || version > 1<<63-1 {
		return Map{}, invalid()
	}
	entries := make([]Entry, 0, count)
	for i := uint64(0); i < count; i++ {
		e, err := readEntry(r)
		if err != nil {
			return Map{}, err
		}
		entries = append(entries, e)
	}
	if !r.IsEmpty() || entries[0].Lo != 0 || !entries[len(entries)-1].Unbounded {
		return Map{}, invalid()
	}
	for i, e := range entries {
		if e.Version == 0 || e.Version > version || (i > 0 && (entries[i-1].Unbounded || entries[i-1].Hi != e.Lo)) {
			return Map{}, invalid()
		}
	}
	return Map{Version: version, Entries: entries}, nil
}

// EncodeMap writes m as a directory answers it (for tests and fakes).
func EncodeMap(m Map) []byte {
	w := new(wire.Writer).U64(m.Version).U64(uint64(len(m.Entries)))
	for _, e := range m.Entries {
		has, hi := uint64(1), e.Hi
		if e.Unbounded {
			has, hi = 0, 0
		}
		w.U64(e.Lo).U64(has).U64(hi).Bytes([]byte(e.Target)).U64(e.Version).Bytes(e.Meta)
	}
	return w.Finish()
}

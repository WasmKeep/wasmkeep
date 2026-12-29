package kv

import (
	"errors"
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
)

// MapClient is the key-value API on a sharded map (ADR 0049): keys spread
// over the shards of a map that [shard.Admin] splits and merges while the
// app writes. The shard and directory classes are Rust or TypeScript; this
// client speaks their `wasmkeep-shard/v1/` wire through the app's
// [call.Actors].
//
//	users := kv.NewMap("kv", "users", wasmkeep.Actors).Route(shard.Shape(4))
//	version, err := users.Put("user:42", []byte("Ada"))
//
// A shard checks every key against its own ranges. When the key is not
// its (a `moved` refusal) or its range is moving (a `closed` refusal), the
// request was not run: the client reads the map and sends it again, for at
// most RetryFor (10 s by default), then reports [Closed]. Only those
// refusals are retried: a failed call or any other answer is the
// request's, and a write that may have run is never sent again. No read
// cache. Not safe for concurrent use.
type MapClient struct {
	names   shard.Names
	actors  call.Actors
	route   shard.Route
	retryMs uint64
	io      *shard.Io
	// answered is the shard that served the last key request.
	answered *Answered
}

// Answered is which shard answered a [MapClient]'s last key request
// ([MapClient.LastAnswered]): the one called last (`class/name`). Version is
// the map version of the range that served it; nil from a shard before
// 0.16.1, and through a [call.Caller] ([NewMapped]), which has no headers.
type Answered struct {
	Shard   string
	Version *uint64
}

// LastAnswered is the shard that answered the last key request (Get, a
// write or a delete): nil if it got no shard's answer (a refusal for the
// whole retry time, a failed call). Set on a conflict too, which is that
// shard's answer.
func (c *MapClient) LastAnswered() *Answered {
	if c.answered == nil {
		return nil
	}
	a := *c.answered
	return &a
}

// NewMap reaches map (`a-z`, `0-9`, `_`, `-`, at most 48) of the shard class
// class, with the directory class `directory` and the route
// [shard.Directory], through actors.
func NewMap(class, m string, actors call.Actors) *MapClient {
	return &MapClient{names: shard.NewNames(class, m), actors: actors, route: shard.Directory(), retryMs: shard.RetryForMs}
}

// NewMapped is [NewMap] through c.
//
// Deprecated: use [NewMap] with wasmkeep.Actors. A [call.Caller] calls one
// actor at a time and gives no headers, so a listing asks one shard after the
// other, and [Answered] has no version.
func NewMapped(class, m string, c call.Caller) *MapClient { return NewMap(class, m, call.OneByOne(c)) }

// Route sets where a request goes first: [shard.Shape], [shard.Snapshot]
// or [shard.Directory]. Returns the client.
func (c *MapClient) Route(r shard.Route) *MapClient { c.route = r; return c }

// DirectoryClass sets the directory class. Returns the client.
func (c *MapClient) DirectoryClass(class string) *MapClient {
	c.names.DirectoryClass = class
	return c
}

// RetryFor sets how long a request follows refusals before it reports
// [Closed]. Returns the client.
func (c *MapClient) RetryFor(ms uint64) *MapClient { c.retryMs = ms; return c }

// WithIo replaces the clock, the sleep, the randomness and the directory
// (for tests). Returns the client.
func (c *MapClient) WithIo(io shard.Io) *MapClient { c.io = &io; return c }

func (c *MapClient) liveIo() shard.Io {
	if c.io != nil {
		return *c.io
	}
	return shard.LiveIo(directory.New(c.names.Directory(), call.CallerOf(c.actors)))
}

// convert is a shard error as the key-value client reports it.
func convert(err error) error {
	var e *shard.Error
	if !errors.As(err, &e) {
		return err
	}
	switch e.Kind {
	case shard.Closed:
		return ErrClosed
	case shard.Storage:
		return &Error{Kind: Storage, Detail: e.Message}
	}
	return &Error{Kind: Call, Detail: e.Error()}
}

func (c *MapClient) send(key, method string, headers [][2]string, body []byte, served func(status uint16, body []byte) error) error {
	if err := checkKey(key); err != nil {
		return err
	}
	// This client reads the hint of a `409 moved` (ADR 0049).
	headers = append(headers, [2]string{shard.HintHeader, "1"})
	path := shard.Prefix + "kv/k/" + wire.Hex([]byte(key))
	c.answered = nil
	err := shard.Routed(c.names, &c.route, directory.Point(key), c.retryMs, c.liveIo(), func(target string) (bool, shard.Refusal, error) {
		answer, err := call.Known(target)(c.actors.Call(call.Request{Address: target, Method: method, Path: path, Headers: headers, Body: body}))
		if err != nil {
			// The request may have run: never sent again.
			return false, shard.Refusal{}, callFailed(err)
		}
		if a, ok := shard.ParseRefusal(answer.Status, answer.Body); ok {
			return false, a, nil
		}
		c.answered = &Answered{Shard: target}
		if h, ok := answer.Header(shard.VersionHeader); ok {
			if v, err := strconv.ParseUint(h, 10, 64); err == nil {
				c.answered.Version = &v
			}
		}
		return true, shard.Refusal{}, served(answer.Status, answer.Body)
	})
	return convert(err)
}

// DecodeMappedEntry reads a mapped shard's entry: its version, its expiry
// (0: none) and the value. Bytes after them are ignored (the `v1` rule).
func DecodeMappedEntry(body []byte) (*Entry, bool) {
	r := wire.NewReader(body)
	version, ok1 := r.U64()
	expires, ok2 := r.U64()
	value, ok3 := r.Bytes()
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}
	return &Entry{Value: value, Version: version, ExpiresAt: expires}, true
}

func mappedVersion(body []byte) (uint64, error) {
	v, ok := wire.NewReader(body).U64()
	if !ok {
		return 0, writeError(200, body)
	}
	return v, nil
}

// Get returns the entry at key (nil if absent or expired).
func (c *MapClient) Get(key string) (*Entry, error) {
	var entry *Entry
	err := c.send(key, "GET", [][2]string{}, []byte{}, func(status uint16, body []byte) error {
		switch status {
		case 200:
			e, ok := DecodeMappedEntry(body)
			if !ok {
				return badReply()
			}
			entry = e
			return nil
		case 404:
			return nil
		}
		return refused(status, body)
	})
	return entry, err
}

// Put stores value at key (durably); returns the new version.
func (c *MapClient) Put(key string, value []byte) (uint64, error) {
	return c.PutWith(key, value, PutOptions{})
}

// CompareAndSet stores value only if key meets expected ([Absent] or
// [Version]); an error of kind [Conflict] otherwise.
func (c *MapClient) CompareAndSet(key string, expected Expect, value []byte) (uint64, error) {
	return c.PutWith(key, value, PutOptions{Expect: expected})
}

// PutWith stores value at key with options; returns the new version.
func (c *MapClient) PutWith(key string, value []byte, options PutOptions) (uint64, error) {
	durable := "1"
	if options.Local {
		durable = "0"
	}
	headers := [][2]string{{hdrExpect, options.Expect.encode()}, {hdrDurable, durable}}
	if options.TTLMs != nil {
		headers = append(headers, [2]string{hdrTTL, strconv.FormatUint(*options.TTLMs, 10)})
	}
	if value == nil {
		value = []byte{}
	}
	var version uint64
	err := c.send(key, "PUT", headers, value, func(status uint16, body []byte) error {
		switch status {
		case 200:
			v, err := mappedVersion(body)
			if err == nil && v == 0 {
				return writeError(200, body)
			}
			version = v
			return err
		case 409:
			return ErrConflict
		}
		return writeError(status, body)
	})
	return version, err
}

// Delete removes key; true if it was there.
func (c *MapClient) Delete(key string) (bool, error) { return c.deleteWith(key, Any()) }

// DeleteIf removes key only if it holds version; an error of kind
// [Conflict] otherwise.
func (c *MapClient) DeleteIf(key string, version uint64) (bool, error) {
	return c.deleteWith(key, Version(version))
}

func (c *MapClient) deleteWith(key string, expect Expect) (bool, error) {
	var removed bool
	err := c.send(key, "DELETE", [][2]string{{hdrExpect, expect.encode()}}, []byte{}, func(status uint16, body []byte) error {
		switch status {
		case 200:
			v, err := mappedVersion(body)
			if v > 1 {
				return writeError(200, body)
			}
			removed = v == 1
			return err
		case 409:
			return ErrConflict
		}
		return writeError(status, body)
	})
	return removed, err
}

// DecodeListing reads a mapped shard's listing: the ranges it serves, then
// its keys as a nested body. Bytes after the fields, in either, are
// ignored.
func DecodeListing(body []byte) ([]shard.Span, []string, bool) {
	r := wire.NewReader(body)
	n, ok := r.U64()
	if !ok || n > 4096 {
		return nil, nil, false
	}
	var spans []shard.Span
	for i := uint64(0); i < n; i++ {
		lo, ok1 := r.U64()
		has, ok2 := r.U64()
		hi, ok3 := r.U64()
		if !ok1 || !ok2 || !ok3 {
			return nil, nil, false
		}
		switch {
		case has == 0 && hi == 0:
			spans = append(spans, shard.Span{Lo: lo, Unbounded: true})
		case has == 1 && hi > lo:
			spans = append(spans, shard.Span{Lo: lo, Hi: hi})
		default:
			return nil, nil, false
		}
	}
	nested, ok := r.Bytes()
	if !ok {
		return nil, nil, false
	}
	k := wire.NewReader(nested)
	count, ok := k.U64()
	if !ok {
		return nil, nil, false
	}
	var keys []string
	for i := uint64(0); i < count; i++ {
		key, ok := k.Bytes()
		if !ok {
			return nil, nil, false
		}
		keys = append(keys, string(key))
	}
	return spans, keys, true
}

// coversOnce reports whether spans cover every point exactly once.
func coversOnce(spans []shard.Span) bool {
	sorted := append([]shard.Span(nil), spans...)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j].Lo < sorted[j-1].Lo; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	next, end := uint64(0), false
	for _, s := range sorted {
		if end || s.Lo != next {
			return false
		}
		if s.Unbounded {
			end = true
		} else {
			next = s.Hi
		}
	}
	return end
}

// List returns up to limit keys starting with prefix, in byte order. It
// asks every shard the map names (16 at once), and is accepted only
// when the shards' served ranges cover the whole map exactly once: while a
// range moves it waits and asks again, up to RetryFor, then [Closed]. Not a
// snapshot across shards.
func (c *MapClient) List(prefix string, limit uint32) ([]string, error) {
	return c.list(prefix, nil, limit)
}

// ListAfter is [MapClient.List] from after (exclusive).
func (c *MapClient) ListAfter(prefix, after string, limit uint32) ([]string, error) {
	return c.list(prefix, &after, limit)
}

func (c *MapClient) list(keyPrefix string, after *string, limit uint32) ([]string, error) {
	if err := c.names.Validate(); err != nil {
		return nil, convert(err)
	}
	io := c.liveIo()
	deadline := shard.SatAdd(io.NowMs(), c.retryMs)
	path := shard.Prefix + "kv/list?prefix=" + wire.Hex([]byte(keyPrefix)) + "&limit=" + strconv.FormatUint(uint64(limit), 10)
	if after != nil {
		path += "&after=" + wire.Hex([]byte(*after))
	}
	wait := uint64(50)
	for {
		m, err := io.Entries()
		if err != nil {
			return nil, convert(err)
		}
		var targets []string
		seen := map[string]bool{}
		for _, e := range m.Entries {
			t, err := shard.TargetOf(c.names, e.Target)
			if err != nil {
				return nil, convert(err)
			}
			if !seen[t] {
				seen[t] = true
				targets = append(targets, t)
			}
		}
		var spans []shard.Span
		var pages [][]string
		complete := true
		for at := 0; at < len(targets); at += call.MaxMany {
			some := targets[at:min(at+call.MaxMany, len(targets))]
			requests := make([]call.Request, len(some))
			for i, t := range some {
				requests[i] = call.Request{Address: t, Method: "GET", Path: path, Headers: [][2]string{}, Body: []byte{}}
			}
			for i, r := range c.actors.CallMany(requests) {
				answer, err := call.Known(some[i])(r.Answer, r.Err)
				if err != nil {
					return nil, &Error{Kind: Call, Detail: "listing a shard: " + err.Error()}
				}
				if _, ok := shard.ParseRefusal(answer.Status, answer.Body); ok {
					complete = false
					continue
				}
				if answer.Status != 200 {
					return nil, refused(answer.Status, answer.Body)
				}
				s, keys, ok := DecodeListing(answer.Body)
				if !ok {
					return nil, badReply()
				}
				spans = append(spans, s...)
				pages = append(pages, keys)
			}
		}
		if complete && coversOnce(spans) {
			return mergePages(pages, limit), nil
		}
		now := io.NowMs()
		if now >= deadline {
			return nil, ErrClosed
		}
		io.SleepMs(min(wait, deadline-now))
		wait = min(wait*2, 800)
	}
}

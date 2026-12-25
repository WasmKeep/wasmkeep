// Package blobs is files (ADR 0030): kept in the app's part of the bucket,
// or on the node's disk without one, in the actor's own namespace. No call
// names another's.
//
//	info, err := blobs.Put("photos/1.jpg", body, blobs.PutOptions{ContentType: "image/jpeg", IfAbsent: true})
//	if errors.Is(err, blobs.ErrConflict) { /* there is one already */ }
//	file, err := blobs.Get("photos/1.jpg") // nil if there is none
//	for info, err := range blobs.ListAll("photos/", 0) { ... }
//
// A key is 1 to 512 bytes of `[A-Za-z0-9._~-]` and `/`, in segments that are
// not empty, `.` or `..`. [Get] and [Put] take a whole file, up to 16 MiB;
// [OpenRead] and [OpenWrite] take a larger one in parts. A component that does
// not use this package imports no `wasmkeep:actor/blobs`.
//
// Every error is an [*Error].
package blobs

import "io"

// Kind is why a call was refused or failed: the WIT's `blob-error` cases.
type Kind string

const (
	// InvalidKey: not a key.
	InvalidKey Kind = "invalid-key"
	// TooLarge: past a size limit.
	TooLarge Kind = "too-large"
	// QuotaExceeded: the app is over its stored-bytes limit.
	QuotaExceeded Kind = "quota-exceeded"
	// Conflict: a write's condition did not hold.
	Conflict Kind = "conflict"
	// NotAllowed: refused as asked.
	NotAllowed Kind = "not-allowed"
	// Unavailable: the bucket or disk failed or did not answer in time. It is
	// not known whether a write landed: read the file before writing again.
	Unavailable Kind = "unavailable"
)

// Error is a call the host refused or failed. Match a kind with errors.Is
// and the sentinels ([ErrConflict], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is the host's text, for InvalidKey, NotAllowed and Unavailable.
	Detail string
}

func (e *Error) Error() string {
	if e.Detail == "" {
		return string(e.Kind)
	}
	return string(e.Kind) + ": " + e.Detail
}

// Is matches any *Error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

// The sentinels, one per kind: errors.Is(err, blobs.ErrConflict) holds for
// any *Error of that kind.
var (
	ErrInvalidKey    = &Error{Kind: InvalidKey}
	ErrTooLarge      = &Error{Kind: TooLarge}
	ErrQuotaExceeded = &Error{Kind: QuotaExceeded}
	ErrConflict      = &Error{Kind: Conflict}
	ErrNotAllowed    = &Error{Kind: NotAllowed}
	ErrUnavailable   = &Error{Kind: Unavailable}
)

// Info is a file's information.
type Info struct {
	Key  string
	Size uint64
	// ContentType is as given when written; `application/octet-stream` if
	// none was.
	ContentType string
	// ETag is opaque: compare, never parse.
	ETag string
	// ModifiedMs is in ms since the Unix epoch, by the bucket's clock.
	ModifiedMs uint64
}

// File is a whole file: its information and its bytes.
type File struct {
	Info Info
	Body []byte
}

// PutOptions is what a write stores and when. The zero value: no content
// type, whatever is there.
type PutOptions struct {
	// ContentType is `type/subtype` with optional parameters;
	// `application/octet-stream` by default.
	ContentType string
	// IfAbsent writes only if no file has this key ([Conflict] otherwise).
	IfAbsent bool
	// IfMatch writes only if the file's ETag is this one ([Conflict]
	// otherwise). Not together with IfAbsent.
	IfMatch string
}

// Listing is one page of files, in key order.
type Listing struct {
	Entries []Info
	// Next is the `after` of the next page; "" at the end.
	Next string
}

// DownloadOptions is how a download link is served.
type DownloadOptions struct {
	// ExpiresInSecs is how long the link works: 300 by default, at most
	// 3,600.
	ExpiresInSecs uint32
	// Inline shows the file in the browser instead of downloading it: only
	// for images, audio, video and plain text ([NotAllowed] otherwise).
	Inline bool
	// Filename is the download's (by default the key's last segment).
	Filename string
}

// UploadOptions is what an upload link allows.
type UploadOptions struct {
	// Size is the exact size the browser will send.
	Size        uint64
	ContentType string
	// ExpiresInSecs is how long the link works: 900 by default, at most
	// 3,600.
	ExpiresInSecs uint32
}

// UploadLink is what the browser must send: Method to URL, with exactly
// these headers, and a body of exactly the size given.
type UploadLink struct {
	URL         string
	Method      string
	Headers     [][2]string
	ExpiresAtMs uint64
}

// Head returns the file's information, or nil if there is none.
func Head(key string) (*Info, error) { return hostHead(key) }

// Get returns the whole file, up to 16 MiB ([TooLarge] past it), or nil if
// there is none.
func Get(key string) (*File, error) { return hostGet(key) }

// Put writes the whole file, up to 16 MiB; it returns once it is durable.
func Put(key string, body []byte, options PutOptions) (Info, error) {
	if err := options.check(); err != nil {
		return Info{}, err
	}
	return hostPut(key, body, options)
}

func (o PutOptions) check() error {
	if o.IfAbsent && o.IfMatch != "" {
		return &Error{Kind: NotAllowed, Detail: "if-absent and if-match are exclusive"}
	}
	return nil
}

// ReadOptions is the part of a file that [OpenRead] reads; the zero value, all
// of it.
type ReadOptions struct {
	// Start is the first byte; past the file's end is [NotAllowed].
	Start uint64
	// Length is the most bytes; to the file's end by default (0).
	Length uint64
}

const ended = "the file ended early: a reader works only within the event that opened it"

// Reader is a file being read in parts, by [OpenRead]: an [io.ReadCloser].
type Reader struct {
	Info   Info
	source *source
	left   uint64
}

// Read reads the next bytes into p, at most 64 KiB at once, and gives io.EOF
// at the end. Another error is an [*Error], [Unavailable], when the file breaks
// off before its end: what was read then is not the file.
func (r *Reader) Read(p []byte) (int, error) {
	for r.left > 0 && len(p) > 0 {
		if r.source == nil {
			return 0, &Error{Kind: Unavailable, Detail: ended}
		}
		part, err := r.source.read(min(uint64(len(p)), r.left, 65_536))
		if err != nil {
			r.Close()
			return 0, err
		}
		if len(part) > 0 {
			r.left -= uint64(len(part))
			if r.left == 0 {
				r.Close()
			}
			return copy(p, part), nil
		}
	}
	if len(p) == 0 {
		return 0, nil
	}
	return 0, io.EOF
}

// Close ends the read, before the file's end too. At most 16 are open at once:
// one counts until it is read to its end or closed. The error is always nil.
func (r *Reader) Close() error {
	if r.source != nil {
		r.source.drop()
		r.source = nil
	}
	return nil
}

// OpenRead opens a file of any size to read in parts, or gives nil if there is
// none:
//
//	file, err := blobs.OpenRead("videos/1.mp4", blobs.ReadOptions{})
//	if err != nil || file == nil { ... }
//	defer file.Close()
//	_, err = io.Copy(hash, file)
//
// The reader works only within the event that opened it. At most 16 are open at
// once ([NotAllowed] past it).
func OpenRead(key string, options ReadOptions) (*Reader, error) {
	length := options.Length
	if length == 0 {
		length = ^uint64(0) - options.Start
	}
	r, err := hostOpenRead(key, options.Start, length)
	if r != nil {
		r.left = min(r.Info.Size-options.Start, length)
	}
	return r, err
}

// Writer is a file being written in parts, by [OpenWrite]: an [io.Writer], made
// the file by [Writer.Finish].
type Writer struct {
	sink *sink
	// Why the write is over: every later call says it again.
	failed error
}

// Write adds p to the file. The error is an [*Error]: [TooLarge] past the node's
// limit for one file, [Unavailable] when it has no room to keep the parts; the
// write is over then, and nothing is written.
func (w *Writer) Write(p []byte) (int, error) {
	if w.sink == nil {
		return 0, w.failed
	}
	for at := 0; at < len(p); {
		n, said := w.sink.write(p[at:])
		at += n
		if said == "" {
			continue
		}
		// The host keeps a failed write from becoming the file, and says why.
		w.failed = &Error{Kind: Unavailable, Detail: said}
		if _, err := w.end(); err != nil {
			w.failed = err
		}
		return at, w.failed
	}
	return len(p), nil
}

func (w *Writer) end() (Info, error) {
	sink := w.sink
	w.sink = nil
	return sink.finish()
}

// Finish makes what was written the file, with the condition; it returns once it
// is durable. Until then nothing of it can be read. The error is an [*Error]:
// [Conflict] when the condition does not hold.
func (w *Writer) Finish() (Info, error) {
	if w.sink == nil {
		return Info{}, w.failed
	}
	return w.end()
}

// Abandon gives the write up: nothing is written. After [Writer.Finish] it does
// nothing, so it can be deferred. A write neither finished nor given up is given
// up when its event ends.
func (w *Writer) Abandon() {
	if w.sink != nil {
		w.sink.drop()
		w.sink = nil
	}
}

// OpenWrite starts writing a file in parts, up to the node's limit for one file
// (`--max-blob-bytes`, 1 GiB by default; with a condition, 16 MiB):
//
//	file, err := blobs.OpenWrite("exports/1.csv", blobs.PutOptions{ContentType: "text/csv"})
//	if err != nil { ... }
//	defer file.Abandon()
//	for _, row := range rows {
//		fmt.Fprintln(file, row)
//	}
//	info, err := file.Finish() // now it is the file
//
// The writer works only within the event that opened it. At most 16 are open at
// once ([NotAllowed] past it).
func OpenWrite(key string, options PutOptions) (*Writer, error) {
	if err := options.check(); err != nil {
		return nil, err
	}
	sink, err := hostOpenWrite(key, options)
	if err != nil {
		return nil, err
	}
	return &Writer{sink: sink, failed: &Error{Kind: NotAllowed, Detail: "the upload is closed"}}, nil
}

// Delete removes the file if it exists; durable when it returns.
func Delete(key string) error { return hostDelete(key) }

// List returns one page of the files whose key starts with prefix (as a
// string: `up` finds `uploads/a`), after the key after ("": from the start),
// at most limit of them (1 to 1,000; 0: 1,000).
func List(prefix, after string, limit uint32) (Listing, error) {
	if limit == 0 {
		limit = 1_000
	}
	return hostList(prefix, after, limit)
}

// ListAll is every file whose key starts with prefix, page after page of
// pageSize (0: 1,000), for a range loop. A page may be short, or empty, with
// more after it: this follows Next, not the page's length. An error is the
// last thing it gives.
func ListAll(prefix string, pageSize uint32) func(yield func(Info, error) bool) {
	return func(yield func(Info, error) bool) {
		after := ""
		for {
			page, err := List(prefix, after, pageSize)
			if err != nil {
				yield(Info{}, err)
				return
			}
			for _, info := range page.Entries {
				if !yield(info, nil) {
					return
				}
			}
			if page.Next == "" {
				return
			}
			after = page.Next
		}
	}
}

// LinkDownload is a link a browser downloads the file from, without this
// code.
func LinkDownload(key string, options DownloadOptions) (string, error) {
	return hostLinkDownload(key, options)
}

// LinkUpload is a link a browser uploads one new file to, without this code.
func LinkUpload(key string, options UploadOptions) (UploadLink, error) {
	return hostLinkUpload(key, options)
}

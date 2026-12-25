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
// not empty, `.` or `..`. The calls are buffered (a whole file, up to 16
// MiB); streams are not in this SDK yet. A component that does not use this
// package imports no `wasmkeep:actor/blobs`.
//
// Every error is an [*Error].
package blobs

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
	if options.IfAbsent && options.IfMatch != "" {
		return Info{}, &Error{Kind: NotAllowed, Detail: "if-absent and if-match are exclusive"}
	}
	return hostPut(key, body, options)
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

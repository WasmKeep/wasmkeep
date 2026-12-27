// Package s3 reads and writes objects in an app's own bucket.
// A nil result from Head or Get means no such key.
package s3

type Error struct {
	Kind, Detail string
	Status       uint16
	Code         string
}

func (e *Error) Error() string {
	if e.Detail == "" {
		return e.Kind
	}
	return e.Kind + ": " + e.Detail
}
func (e *Error) SafeToRetry() bool    { return e.Kind == "unavailable" }
func (e *Error) UnknownOutcome() bool { return e.Kind == "unknown-outcome" || e.Kind == "timeout" }

type Info struct {
	Size              uint64
	ContentType, ETag string
	ModifiedMs        *uint64
}
type Object struct {
	Info Info
	Body []byte
}
type Entry struct {
	Key        string
	Size       uint64
	ETag       string
	ModifiedMs *uint64
}
type Page struct {
	Entries []Entry
	Next    string
}

type Options struct{ TimeoutMs uint32 }
type ByteRange struct{ Offset, Length uint64 }
type GetOptions struct {
	Range     *ByteRange
	TimeoutMs uint32
}
type PutOptions struct {
	ContentType string
	IfAbsent    bool
	// Use the ETag as returned, with its quotes. An empty ETag is
	// rejected by the host. Only nil leaves the condition out.
	IfMatch   *string
	TimeoutMs uint32
}
type ListOptions struct {
	After            string
	Limit, TimeoutMs uint32
}
type DownloadOptions struct {
	ContentType, ContentDisposition string
	Seconds, TimeoutMs              uint32
}
type UploadOptions struct {
	Size               uint64
	ContentType        string
	Seconds, TimeoutMs uint32
}

func optional[T comparable](v T) option[T] {
	var zero T
	if v == zero {
		return none[T]()
	}
	return some(v)
}
func ptr[T any](v option[T]) *T {
	if v.IsNone() {
		return nil
	}
	x := v.Some()
	return &x
}
func info(i hostInfo) Info {
	return Info{i.Size, i.ContentType.SomeOr(""), i.Etag.SomeOr(""), ptr(i.ModifiedMs)}
}

func Head(binding, key string, o Options) (*Info, error) {
	r := head(binding, key, hostOptions{TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return nil, lift(r.Err())
	}
	if r.Ok().IsNone() {
		return nil, nil
	}
	i := info(r.Ok().Some())
	return &i, nil
}

func Get(binding, key string, o GetOptions) (*Object, error) {
	part := none[hostRange]()
	if o.Range != nil {
		part = some(hostRange{Offset: o.Range.Offset, Length: o.Range.Length})
	}
	r := get(binding, key, hostGetOptions{Range: part, TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return nil, lift(r.Err())
	}
	if r.Ok().IsNone() {
		return nil, nil
	}
	object := r.Ok().Some()
	return &Object{info(object.Info), object.Body}, nil
}

// Put returns the ETag, or an empty string if the provider omitted it.
func Put(binding, key string, body []byte, o PutOptions) (string, error) {
	match := none[string]()
	if o.IfMatch != nil {
		match = some(*o.IfMatch)
	}
	r := put(binding, key, body, hostPutOptions{
		ContentType: optional(o.ContentType), IfAbsent: o.IfAbsent,
		IfMatch: match, TimeoutMs: optional(o.TimeoutMs),
	})
	if r.IsErr() {
		return "", lift(r.Err())
	}
	return r.Ok().SomeOr(""), nil
}

func Delete(binding, key string, o Options) error {
	r := remove(binding, key, hostOptions{TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return lift(r.Err())
	}
	return nil
}

// List returns one page. Use Next as After while it is nonempty.
func List(binding, prefix string, o ListOptions) (Page, error) {
	r := list(binding, prefix, hostListOptions{After: optional(o.After), Limit: optional(o.Limit), TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return Page{}, lift(r.Err())
	}
	p := Page{Next: r.Ok().Next.SomeOr("")}
	for _, e := range r.Ok().Entries {
		p.Entries = append(p.Entries, Entry{e.Key, e.Size, e.Etag.SomeOr(""), ptr(e.ModifiedMs)})
	}
	return p, nil
}

func LinkDownload(binding, key string, o DownloadOptions) (string, error) {
	r := download(binding, key, hostDownloadOptions{ContentType: optional(o.ContentType), ContentDisposition: optional(o.ContentDisposition), Seconds: optional(o.Seconds), TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return "", lift(r.Err())
	}
	return r.Ok(), nil
}

func LinkUpload(binding, key string, o UploadOptions) (string, error) {
	r := upload(binding, key, hostUploadOptions{Size: o.Size, ContentType: o.ContentType, Seconds: optional(o.Seconds), TimeoutMs: optional(o.TimeoutMs)})
	if r.IsErr() {
		return "", lift(r.Err())
	}
	return r.Ok(), nil
}

//go:build !wasip1 || tinygo

package blobs

// Files on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
	streams "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_io_streams"
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_blobs"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func hostError(e host.BlobError) error {
	switch e.Tag() {
	case host.BlobError_InvalidKey:
		return &Error{Kind: InvalidKey, Detail: e.InvalidKey()}
	case host.BlobError_TooLarge:
		return &Error{Kind: TooLarge}
	case host.BlobError_QuotaExceeded:
		return &Error{Kind: QuotaExceeded}
	case host.BlobError_Conflict:
		return &Error{Kind: Conflict}
	case host.BlobError_NotAllowed:
		return &Error{Kind: NotAllowed, Detail: e.NotAllowed()}
	}
	return &Error{Kind: Unavailable, Detail: e.Unavailable()}
}

func fromInfo(i host.BlobInfo) Info {
	return Info{Key: i.Key, Size: i.Size, ContentType: i.ContentType, ETag: i.Etag, ModifiedMs: i.ModifiedMs}
}

func text(s string) wit.Option[string] {
	if s == "" {
		return wit.None[string]()
	}
	return wit.Some[string](s)
}

func number(n uint32) wit.Option[uint32] {
	if n == 0 {
		return wit.None[uint32]()
	}
	return wit.Some[uint32](n)
}

func hostHead(key string) (*Info, error) {
	r := host.Head(key)
	if r.IsErr() {
		return nil, hostError(r.Err())
	}
	found := r.Ok()
	if found.IsNone() {
		return nil, nil
	}
	info := fromInfo(found.Some())
	return &info, nil
}

func hostGet(key string) (*File, error) {
	r := host.Get(key)
	if r.IsErr() {
		return nil, hostError(r.Err())
	}
	found := r.Ok()
	if found.IsNone() {
		return nil, nil
	}
	file := found.Some()
	return &File{Info: fromInfo(file.F0), Body: file.F1}, nil
}

func writeOptions(options PutOptions) host.WriteOptions {
	condition := host.MakeConditionAny()
	if options.IfAbsent {
		condition = host.MakeConditionAbsent()
	} else if options.IfMatch != "" {
		condition = host.MakeConditionEtag(options.IfMatch)
	}
	return host.WriteOptions{ContentType: text(options.ContentType), Condition: condition}
}

func hostPut(key string, body []byte, options PutOptions) (Info, error) {
	r := host.Put(key, body, writeOptions(options))
	if r.IsErr() {
		return Info{}, hostError(r.Err())
	}
	return fromInfo(r.Ok()), nil
}

// streamFailed is why a stream's call failed; "" when the stream is closed. The
// host's error is released.
func streamFailed(e streams.StreamError) string {
	if e.Tag() != streams.StreamError_LastOperationFailed {
		return ""
	}
	cause := e.LastOperationFailed()
	defer cause.Drop()
	return cause.ToDebugString()
}

// source is the stream of a file being read.
type source struct{ stream *streams.InputStream }

func (s *source) read(most uint64) ([]byte, error) {
	r := s.stream.BlockingRead(most)
	if !r.IsErr() {
		return r.Ok(), nil
	}
	said := streamFailed(r.Err())
	if said == "" {
		said = ended
	}
	return nil, &Error{Kind: Unavailable, Detail: said}
}

func (s *source) drop() { s.stream.Drop() }

func hostOpenRead(key string, start, length uint64) (*Reader, error) {
	// The whole file is asked for without a range: one request less.
	span := wit.None[wit.Tuple2[uint64, uint64]]()
	if start > 0 || length < ^uint64(0) {
		span = wit.Some(wit.Tuple2[uint64, uint64]{F0: start, F1: length})
	}
	r := host.OpenRead(key, span)
	if r.IsErr() {
		return nil, hostError(r.Err())
	}
	if r.Ok().IsNone() {
		return nil, nil
	}
	file := r.Ok().Some()
	return &Reader{Info: fromInfo(file.F0), source: &source{file.F1}}, nil
}

// sink is the upload of a file being written, and its stream.
type sink struct {
	upload *host.Upload
	stream *streams.OutputStream
}

// write writes what there is room for of p: how much, and why it failed.
func (s *sink) write(p []byte) (int, string) {
	failed := func(e streams.StreamError) (int, string) {
		said := streamFailed(e)
		if said == "" {
			said = "the write is closed"
		}
		return 0, said
	}
	room := s.stream.CheckWrite()
	if room.IsErr() {
		return failed(room.Err())
	}
	n := int(min(room.Ok(), uint64(len(p))))
	if n == 0 {
		if r := s.stream.BlockingFlush(); r.IsErr() {
			return failed(r.Err())
		}
		return 0, ""
	}
	if r := s.stream.Write(p[:n]); r.IsErr() {
		return failed(r.Err())
	}
	return n, ""
}

func (s *sink) finish() (Info, error) {
	// The stream is the upload's child: dropped first.
	s.stream.Drop()
	r := host.UploadFinish(s.upload)
	if r.IsErr() {
		return Info{}, hostError(r.Err())
	}
	return fromInfo(r.Ok()), nil
}

func (s *sink) drop() {
	s.stream.Drop()
	s.upload.Drop()
}

func hostOpenWrite(key string, options PutOptions) (*sink, error) {
	r := host.OpenWrite(key, writeOptions(options))
	if r.IsErr() {
		return nil, hostError(r.Err())
	}
	upload := r.Ok()
	body := upload.Body()
	if body.IsErr() {
		upload.Drop()
		return nil, hostError(body.Err())
	}
	return &sink{upload: upload, stream: body.Ok()}, nil
}

func hostDelete(key string) error {
	if r := host.Delete(key); r.IsErr() {
		return hostError(r.Err())
	}
	return nil
}

func hostList(prefix, after string, limit uint32) (Listing, error) {
	r := host.List(prefix, text(after), limit)
	if r.IsErr() {
		return Listing{}, hostError(r.Err())
	}
	page := r.Ok()
	out := Listing{Entries: make([]Info, 0, len(page.Entries)), Next: page.Next.SomeOr("")}
	for _, i := range page.Entries {
		out.Entries = append(out.Entries, fromInfo(i))
	}
	return out, nil
}

func hostLinkDownload(key string, options DownloadOptions) (string, error) {
	disposition := host.MakeDispositionAttachment(text(options.Filename))
	if options.Inline {
		disposition = host.MakeDispositionInline()
	}
	r := host.LinkDownload(key, host.DownloadOptions{
		ExpiresInSecs: number(options.ExpiresInSecs), Disposition: disposition,
	})
	if r.IsErr() {
		return "", hostError(r.Err())
	}
	return r.Ok(), nil
}

func hostLinkUpload(key string, options UploadOptions) (UploadLink, error) {
	r := host.LinkUpload(key, host.UploadOptions{
		Size: options.Size, ContentType: options.ContentType, ExpiresInSecs: number(options.ExpiresInSecs),
	})
	if r.IsErr() {
		return UploadLink{}, hostError(r.Err())
	}
	l := r.Ok()
	out := UploadLink{URL: l.Url, Method: l.Method, ExpiresAtMs: l.ExpiresAtMs}
	for _, h := range l.Headers {
		out.Headers = append(out.Headers, [2]string{h.F0, h.F1})
	}
	return out, nil
}

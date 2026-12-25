//go:build !wasip1 || tinygo

package blobs

// Files on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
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

func hostPut(key string, body []byte, options PutOptions) (Info, error) {
	condition := host.MakeConditionAny()
	if options.IfAbsent {
		condition = host.MakeConditionAbsent()
	} else if options.IfMatch != "" {
		condition = host.MakeConditionEtag(options.IfMatch)
	}
	r := host.Put(key, body, host.WriteOptions{ContentType: text(options.ContentType), Condition: condition})
	if r.IsErr() {
		return Info{}, hostError(r.Err())
	}
	return fromInfo(r.Ok()), nil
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

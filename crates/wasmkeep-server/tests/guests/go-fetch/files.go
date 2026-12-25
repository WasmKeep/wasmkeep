package main

// The files routes (../files-rust says what each does): what every SDK's
// files must do alike. crates/wasmkeep-server/tests/cluster/blobs.rs asks.

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/blobs"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

func filesFailed(err error) wasmkeep.Response {
	status := uint16(503)
	for _, k := range []struct {
		is     error
		status uint16
	}{
		{blobs.ErrInvalidKey, 400},
		{blobs.ErrNotAllowed, 403},
		{blobs.ErrConflict, 409},
		{blobs.ErrTooLarge, 413},
		{blobs.ErrQuotaExceeded, 507},
	} {
		if errors.Is(err, k.is) {
			status = k.status
		}
	}
	return wasmkeep.Text(status, "err:"+err.Error())
}

func filesSaid(text string, err error) wasmkeep.Response {
	if err != nil {
		return filesFailed(err)
	}
	return wasmkeep.Text(200, text)
}

// files answers a files route; false for another path.
func files(req *wasmkeep.Request, path, query string) (wasmkeep.Response, bool) {
	q, _ := url.ParseQuery(query)
	number := func(name string) uint32 {
		n, _ := strconv.ParseUint(q.Get(name), 10, 32)
		return uint32(n)
	}
	missing := wasmkeep.Text(404, "none")
	route, key, _ := strings.Cut(path[1:], "/")
	switch route {
	case "files":
		switch req.Method {
		case "PUT":
			body, err := req.ReadBody()
			if err != nil {
				return wasmkeep.Text(500, err.Error()), true
			}
			i, err := blobs.Put(key, body, blobs.PutOptions{
				ContentType: q.Get("type"),
				IfAbsent:    req.Header("if-none-match") == "*",
				IfMatch:     req.Header("if-match"),
			})
			return filesSaid(fmt.Sprint("ok ", i.ETag, " ", i.Size, " ", i.ContentType), err), true
		case "DELETE":
			return filesSaid("ok", blobs.Delete(key)), true
		}
		file, err := blobs.Get(key)
		if err == nil && file == nil {
			return missing, true
		}
		if err != nil {
			return filesFailed(err), true
		}
		return wasmkeep.Text(200, string(file.Body)), true
	case "info":
		i, err := blobs.Head(key)
		if err == nil && i == nil {
			return missing, true
		}
		if err != nil {
			return filesFailed(err), true
		}
		return wasmkeep.Text(200, fmt.Sprint(i.Size, " ", i.ContentType)), true
	case "all":
		var keys []string
		for i, err := range blobs.ListAll(q.Get("prefix"), number("page")) {
			if err != nil {
				return filesFailed(err), true
			}
			keys = append(keys, i.Key)
		}
		return wasmkeep.Text(200, strings.Join(keys, "\n")), true
	case "page":
		page, err := blobs.List(q.Get("prefix"), q.Get("after"), number("limit"))
		var out strings.Builder
		for _, i := range page.Entries {
			out.WriteString(i.Key + "\n")
		}
		next := page.Next
		if next == "" {
			next = "-"
		}
		return filesSaid(out.String()+"next="+next, err), true
	case "link":
		_, inline := q["inline"]
		return filesSaid(blobs.LinkDownload(key, blobs.DownloadOptions{Inline: inline})), true
	case "upload-link":
		link, err := blobs.LinkUpload(key, blobs.UploadOptions{Size: 10, ContentType: "image/png"})
		return filesSaid(link.URL, err), true
	}
	return wasmkeep.Response{}, false
}

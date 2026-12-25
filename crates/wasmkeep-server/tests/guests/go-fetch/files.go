package main

// The files routes (../files-rust says what each does): what every SDK's
// files must do alike. crates/wasmkeep-server/tests/cluster/blobs.rs asks.

import (
	"errors"
	"fmt"
	"io"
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

// What an event left open, for a later one.
var (
	leftReader *blobs.Reader
	leftWriter *blobs.Writer
)

// readParts reads r to its end in parts of part: how much, and whether each part
// of it is the pattern's from at.
func readParts(r *blobs.Reader, part, at int) (int, string, error) {
	buf := make([]byte, part)
	read, good := 0, "good"
	for {
		n, err := r.Read(buf)
		if err == io.EOF {
			return read, good, nil
		}
		if err != nil {
			return 0, "", err
		}
		if int(buf[0]) != at%251 || int(buf[n-1]) != (at+n-1)%251 {
			good = "bad"
		}
		read += n
		at += n
	}
}

// filesParts answers the streams' routes.
func filesParts(req *wasmkeep.Request, route, key string, q url.Values) wasmkeep.Response {
	number := func(name string) int {
		n, _ := strconv.Atoi(q.Get(name))
		return n
	}
	part, then := number("part"), q.Get("then")
	if part == 0 {
		part = 65_536
	}
	switch {
	case route == "left" && key == "read":
		n, _, err := readParts(leftReader, part, part)
		return filesSaid(fmt.Sprint("read ", n), err)
	case route == "left":
		_, _ = leftWriter.Write([]byte("more"))
		i, err := leftWriter.Finish()
		return filesSaid(fmt.Sprint("ok ", i.Size), err)
	case route == "many":
		var open []*blobs.Reader
		for {
			r, err := blobs.OpenRead(key, blobs.ReadOptions{})
			if err == nil {
				open = append(open, r)
				continue
			}
			for _, r := range open {
				r.Close()
			}
			if r, again := blobs.OpenRead(key, blobs.ReadOptions{}); again == nil {
				r.Close()
				return wasmkeep.Text(200, fmt.Sprint(len(open), " err:", err, " 1"))
			}
			return filesFailed(err)
		}
	case req.Method == "POST":
		w, err := blobs.OpenWrite(key, blobs.PutOptions{IfAbsent: req.Header("if-none-match") == "*"})
		if err != nil {
			return filesFailed(err)
		}
		defer func() {
			if then != "leave" {
				w.Abandon()
			}
		}()
		pattern := make([]byte, part+251)
		for i := range pattern {
			pattern[i] = byte(i % 251)
		}
		n := number("n")
		for at := 0; at < n; at += part {
			if _, err := w.Write(pattern[at%251:][:min(part, n-at)]); err != nil {
				return filesFailed(err)
			}
		}
		switch then {
		case "leave":
			leftWriter = w
			return wasmkeep.Text(200, "left")
		case "abandon":
			return wasmkeep.Text(200, "abandoned")
		}
		i, err := w.Finish()
		return filesSaid(fmt.Sprint("ok ", i.Size), err)
	}
	start := number("start")
	r, err := blobs.OpenRead(key, blobs.ReadOptions{Start: uint64(start), Length: uint64(number("len"))})
	if err != nil {
		return filesFailed(err)
	}
	if r == nil {
		return wasmkeep.Text(404, "none")
	}
	if then == "leave" {
		leftReader = r
		_, err := r.Read(make([]byte, part))
		return filesSaid("left", err)
	}
	n, good, err := readParts(r, part, start)
	return filesSaid(fmt.Sprint(r.Info.Size, " ", n, " ", good), err)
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
	case "parts", "left", "many":
		return filesParts(req, route, key, q), true
	case "link":
		_, inline := q["inline"]
		return filesSaid(blobs.LinkDownload(key, blobs.DownloadOptions{Inline: inline})), true
	case "upload-link":
		link, err := blobs.LinkUpload(key, blobs.UploadOptions{Size: 10, ContentType: "image/png"})
		return filesSaid(link.URL, err), true
	}
	return wasmkeep.Response{}, false
}

package main

import (
	"fmt"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/s3"
)

func bucketAnswer(q string) string {
	const key = "a//b +.jpg"
	failed := func(err error) string {
		e := err.(*s3.Error)
		return fmt.Sprintf("%s %t %t", e.Kind, e.UnknownOutcome(), e.SafeToRetry())
	}
	switch q {
	case "put", "conflict", "lost":
		if q == "put" {
			q = key
		}
		tag, err := s3.Put("main", q, []byte("abc"), s3.PutOptions{ContentType: "image/jpeg", IfAbsent: true})
		if err != nil {
			return failed(err)
		}
		return tag
	case "head":
		i, err := s3.Head("main", key, s3.Options{})
		if err != nil {
			return failed(err)
		}
		if i == nil {
			return "none"
		}
		return fmt.Sprintf("%d %s", i.Size, i.ContentType)
	case "get", "broken":
		if q == "get" {
			q = key
		}
		o, err := s3.Get("main", q, s3.GetOptions{Range: &s3.ByteRange{Offset: 1, Length: 2}})
		if err != nil {
			return failed(err)
		}
		if o == nil {
			return "none"
		}
		return fmt.Sprintf("%d %s", o.Info.Size, o.Body)
	case "list":
		p, err := s3.List("main", "a/", s3.ListOptions{Limit: 1})
		if err != nil {
			return failed(err)
		}
		return p.Entries[0].Key + " " + p.Next
	case "download":
		link, err := s3.LinkDownload("main", key, s3.DownloadOptions{})
		if err != nil {
			return failed(err)
		}
		return fmt.Sprint(strings.Contains(link, "X-Amz-Expires=300&"))
	case "upload":
		link, err := s3.LinkUpload("main", key, s3.UploadOptions{Size: 3, ContentType: "image/jpeg"})
		if err != nil {
			return failed(err)
		}
		return fmt.Sprint(strings.Contains(link, "content-length%3Bcontent-type%3Bhost"))
	}
	if err := s3.Delete("main", key, s3.Options{}); err != nil {
		return failed(err)
	}
	return "ok"
}

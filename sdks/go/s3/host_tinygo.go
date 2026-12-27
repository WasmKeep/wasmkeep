//go:build !wasip1 || tinygo

package s3

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_s3"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

type option[T any] = wit.Option[T]

func some[T any](v T) option[T] { return wit.Some(v) }
func none[T any]() option[T]    { return wit.None[T]() }

type hostInfo = host.Info
type hostRange = host.ByteRange
type hostOptions = host.Options
type hostGetOptions = host.GetOptions
type hostPutOptions = host.PutOptions
type hostListOptions = host.ListOptions
type hostDownloadOptions = host.DownloadOptions
type hostUploadOptions = host.UploadOptions

var (
	head     = host.Head
	get      = host.Get
	put      = host.Put
	remove   = host.Delete
	list     = host.List
	download = host.LinkDownload
	upload   = host.LinkUpload
)

func lift(e host.Error) error {
	switch e.Tag() {
	case host.Error_Conflict:
		return &Error{Kind: "conflict"}
	case host.Error_Bucket:
		b := e.Bucket()
		return &Error{Kind: "bucket", Status: b.Status, Code: b.Code, Detail: b.Code}
	}
	switch c := e.Connect(); c.Tag() {
	case connect.ConnectError_NotAllowed:
		return &Error{Kind: "not-allowed", Detail: c.NotAllowed()}
	case connect.ConnectError_Unavailable:
		return &Error{Kind: "unavailable", Detail: c.Unavailable()}
	case connect.ConnectError_Timeout:
		return &Error{Kind: "timeout"}
	case connect.ConnectError_TooLarge:
		return &Error{Kind: "too-large"}
	default:
		return &Error{Kind: "unknown-outcome", Detail: c.UnknownOutcome()}
	}
}

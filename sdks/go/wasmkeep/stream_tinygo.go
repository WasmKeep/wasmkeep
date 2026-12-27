//go:build !wasip1 || tinygo

package wasmkeep

import (
	httpstream "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_http_stream"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

type streamHeader = wit.Tuple2[string, string]
type streamFailure = httpstream.Failure

func openStream(method, url string, headers []streamHeader, body []byte, timeout, limit uint32) wit.Result[httpstream.Head, httpstream.Failure] {
	return httpstream.Open(method, url, headers, body, timeout, limit)
}
func readStream(id uint64) wit.Result[wit.Option[[]byte], httpstream.Failure] { return httpstream.Read(id) }
func streamEvents(id uint64) wit.Result[wit.Option[[]httpstream.ServerEvent], httpstream.Failure] {
	return httpstream.Events(id)
}
func closeStream(id uint64) { httpstream.Close(id) }

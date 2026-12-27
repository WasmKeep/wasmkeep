//go:build !wasip1 || tinygo

package webhook

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_webhook"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

type hostFormat = host.Format
type hostHeader = wit.Tuple2[string, []byte]
type hostTolerance = wit.Option[uint32]
type hostCall func([]byte, []hostHeader, []string, hostFormat, hostTolerance) wit.Result[host.Verified, host.Reason]

var (
	hostVerify      = host.Verify
	makeHex         = host.MakeFormatHex
	makeTimestamped = host.MakeFormatTimestamped
	makeStandard    = host.MakeFormatStandard
	someSeconds     = wit.Some[uint32]
	reasons         = [...]Reason{
		host.Reason_NoSignature:       NoSignature,
		host.Reason_Malformed:         Malformed,
		host.Reason_NoMatch:           NoMatch,
		host.Reason_TooOld:            TooOld,
		host.Reason_TooFarInTheFuture: TooFarInTheFuture,
		host.Reason_BadSecret:         BadSecret,
	}
)

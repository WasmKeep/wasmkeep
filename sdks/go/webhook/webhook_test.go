//go:build !wasip1 || tinygo

package webhook

import (
	"bytes"
	"encoding/hex"
	"os"
	"strconv"
	"strings"
	"testing"

	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_webhook"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func TestVectors(t *testing.T) {
	data, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/webhook/verify-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
		f := strings.Split(line, "|")
		body, err := hex.DecodeString(f[2])
		if err != nil {
			t.Fatal(err)
		}
		var headers [][2]string
		if f[3] != "" {
			for _, pair := range strings.Split(f[3], ";") {
				k, v, _ := strings.Cut(pair, ":")
				headers = append(headers, [2]string{k, v})
			}
		}
		format := map[string]Format{"hex": Hex("x-sig"), "timestamped": Timestamped("x-sig"), "standard": Standard()}[f[1]]
		var tolerance *uint32
		if f[6] != "" {
			v, _ := strconv.Atoi(f[6])
			s := uint32(v)
			tolerance = &s
		}
		call := func(b []byte, pairs []hostHeader, keys []string, scheme hostFormat, seconds hostTolerance) wit.Result[host.Verified, host.Reason] {
			if !bytes.Equal(b, body) || len(pairs) != len(headers) || strings.Join(keys, ";") != f[4] || seconds.IsSome() != (tolerance != nil) || (tolerance != nil && seconds.Some() != *tolerance) {
				t.Fatal(f[0])
			}
			for i, p := range pairs {
				if p.F0 != headers[i][0] || string(p.F1) != headers[i][1] {
					t.Fatal(f[0])
				}
			}
			if []string{"hex", "timestamped", "standard"}[scheme.Tag()] != f[1] {
				t.Fatal(f[0])
			}
			if f[7] != "ok" {
				for i, reason := range reasons {
					if string(reason) == f[7] {
						return wit.Err[host.Verified, host.Reason](uint8(i))
					}
				}
				t.Fatal(f[0])
			}
			var v host.Verified
			if f[8] != "" {
				v.Id = wit.Some(f[8])
			}
			if f[9] != "" {
				stamp, _ := strconv.ParseUint(f[9], 10, 64)
				v.Timestamp = wit.Some(stamp)
			}
			return wit.Ok[host.Verified, host.Reason](v)
		}
		got, err := verify(call, body, headers, strings.Split(f[4], ";"), format, tolerance)
		if err != nil {
			if err.Error() != f[7] {
				t.Fatal(f[0])
			}
			continue
		}
		if f[7] != "ok" || got.ID != f[8] || (got.Timestamp != nil) != (f[9] != "") || (got.Timestamp != nil && strconv.FormatUint(*got.Timestamp, 10) != f[9]) {
			t.Fatal(f[0])
		}
	}
}

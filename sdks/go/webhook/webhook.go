// Package webhook verifies the raw request on the host. The app deduplicates signed IDs.
package webhook

// Reason is for the log. Answer 401 without it.
type Reason string

func (r Reason) Error() string { return string(r) }

const (
	NoSignature       Reason = "no-signature"
	Malformed         Reason = "malformed"
	NoMatch           Reason = "no-match"
	TooOld            Reason = "too-old"
	TooFarInTheFuture Reason = "too-far-in-the-future"
	BadSecret         Reason = "bad-secret"
)

// Format names a signature header for Hex and Timestamped.
type Format struct {
	kind   string
	header string
}

func Hex(header string) Format         { return Format{"hex", header} }
func Timestamped(header string) Format { return Format{"timestamped", header} }
func Standard() Format                 { return Format{kind: "standard"} }

// Verified carries the signed ID for Standard and Unix seconds for both timed formats.
type Verified struct {
	ID        string
	Timestamp *uint64
}

// Verify checks body with every occurrence of each required header (pass req.Headers).
// A nil tolerance allows 300 seconds in either direction.
func Verify(body []byte, headers [][2]string, secrets []string, format Format, tolerance *uint32) (Verified, error) {
	return verify(hostVerify, body, headers, secrets, format, tolerance)
}

func verify(call hostCall, body []byte, headers [][2]string, secrets []string, format Format, tolerance *uint32) (Verified, error) {
	var scheme hostFormat
	switch format.kind {
	case "hex":
		scheme = makeHex(format.header)
	case "timestamped":
		scheme = makeTimestamped(format.header)
	case "standard":
		scheme = makeStandard()
	default:
		return Verified{}, Malformed
	}
	pairs := make([]hostHeader, len(headers))
	for i, h := range headers {
		pairs[i] = hostHeader{F0: h[0], F1: []byte(h[1])}
	}
	var seconds hostTolerance
	if tolerance != nil {
		seconds = someSeconds(*tolerance)
	}
	result := call(body, pairs, secrets, scheme, seconds)
	if result.IsErr() {
		return Verified{}, reasons[result.Err()]
	}
	v := result.Ok()
	out := Verified{ID: v.Id.SomeOr("")}
	if v.Timestamp.IsSome() {
		seconds := v.Timestamp.Some()
		out.Timestamp = &seconds
	}
	return out, nil
}

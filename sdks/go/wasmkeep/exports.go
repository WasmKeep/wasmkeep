//go:build tinygo.wasm || wasm

package wasmkeep

// The component's exports, registered only when built for Wasm (TinyGo's
// wasip2 target), and reading a request's body: on the host, `go test`
// links without the host's functions.
import (
	"go.bytecodealliance.org/cm"

	incominghandler "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/http/incoming-handler"
	httptypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/http/types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasmkeep/actor/actor"
	actorbase "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasmkeep/actor/actor-base"
)

type hookResult = cm.Result[string, struct{}, string]

func hookOK() hookResult { return cm.OK[hookResult](struct{}{}) }

func hookErr(err error) hookResult {
	msg := err.Error()
	if msg == "" {
		msg = "failed"
	}
	return cm.Err[hookResult](msg)
}

func init() {
	readIncoming = readBody
	actor.Exports.OnInit = func() hookResult {
		if current.Init == nil {
			return hookOK()
		}
		if err := current.Init(); err != nil {
			return hookErr(err)
		}
		return hookOK()
	}
	actor.Exports.OnAlarm = func() hookResult {
		if current.Alarm == nil {
			return hookOK()
		}
		if err := current.Alarm(); err != nil {
			return hookErr(err)
		}
		return hookOK()
	}
	actor.Exports.OnWebsocketOpen = func(conn uint64, path string) hookResult {
		if current.Open == nil {
			if current.Message == nil {
				return cm.Err[hookResult]("this actor takes no WebSockets")
			}
			return hookOK()
		}
		if err := current.Open(conn, path); err != nil {
			return hookErr(err)
		}
		return hookOK()
	}
	actor.Exports.OnWebsocketMessage = func(conn uint64, msg actorbase.Message) {
		if current.Message == nil {
			return
		}
		if t := msg.Text(); t != nil {
			current.Message(conn, []byte(*t), false)
		} else if b := msg.Binary(); b != nil {
			current.Message(conn, b.Slice(), true)
		}
	}
	actor.Exports.OnWebsocketClose = func(conn uint64, code uint16, reason string) {
		if current.Close != nil {
			current.Close(conn, code, reason)
		}
	}
	incominghandler.Exports.Handle = func(req httptypes.IncomingRequest, out httptypes.ResponseOutparam) {
		r := incoming(req)
		var resp Response
		if current.Fetch == nil {
			resp = Text(404, "no fetch handler\n")
		} else {
			resp = current.Fetch(r)
		}
		r.release()
		respond(out, resp)
	}
}

// readBody reads a request's whole body: nil and errIncomplete if it
// broke off, whether its stream failed or its trailers report an error.
func readBody(req httptypes.IncomingRequest) ([]byte, error) {
	consumed := req.Consume()
	body := consumed.OK()
	if body == nil {
		return nil, errIncomplete
	}
	streamResult := body.Stream()
	stream := streamResult.OK()
	if stream == nil {
		body.ResourceDrop()
		return nil, errIncomplete
	}
	out := []byte{}
	var err error
	for {
		chunk := stream.BlockingRead(65536)
		if e := chunk.Err(); e != nil {
			if !e.Closed() { // closed is the stream's end
				err = errIncomplete
			}
			// The error's handle is released, or the host keeps it.
			if f := e.LastOperationFailed(); f != nil {
				f.ResourceDrop()
			}
			break
		}
		out = append(out, chunk.OK().Slice()...)
	}
	stream.ResourceDrop()
	if err != nil {
		body.ResourceDrop()
		return nil, err
	}
	// The stream ended: the body is complete only if its trailers say so.
	trailers := httptypes.IncomingBodyFinish(*body)
	got := trailers.Get()
	if got.None() {
		ready := trailers.Subscribe()
		ready.Block()
		ready.ResourceDrop()
		got = trailers.Get()
	}
	received, err := bodyCompletion(got)
	// Trailers received are the future's child: dropped first.
	if received != nil {
		received.ResourceDrop()
	}
	trailers.ResourceDrop()
	if err != nil {
		return nil, err
	}
	return out, nil
}

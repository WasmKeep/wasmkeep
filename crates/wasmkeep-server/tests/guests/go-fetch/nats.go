package main

// `GET /nats/<question>?<name>`: what every SDK's NATS client must answer alike
// (../nats-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).

import (
	"errors"
	"fmt"
	"time"

	"github.com/wasmkeep/wasmkeep/sdks/go/nats"
)

func natsFailed(err error) string {
	var e *nats.Error
	if !errors.As(err, &e) {
		panic(err)
	}
	codes := "- -"
	if e.Kind == nats.JetStream {
		codes = fmt.Sprint(e.Code, " ", e.ErrCode)
	}
	return fmt.Sprintf("%s %s %s %s: %s", e.Kind, codes, yes(e.UnknownOutcome), yes(e.SafeToRetry()), e)
}

func natsPublished(err error) string {
	if err != nil {
		return natsFailed(err)
	}
	return "published"
}

func natsAck(a nats.Ack, err error) string {
	if err != nil {
		return natsFailed(err)
	}
	return fmt.Sprint(a.Stream, " ", a.Sequence, " ", a.Duplicate)
}

func natsReply(r *nats.Reply, err error) string {
	if err != nil {
		return natsFailed(err)
	}
	return string(r.Payload) + " " + r.Header("x-langs")
}

// natsAnswer answers question (the path after /nats/) on name.
func natsAnswer(question, name string) string {
	one := []byte("1")
	switch question {
	case "publish":
		return natsPublished(nats.Publish("main", name+".heard", one))
	case "stream":
		return natsAck(nats.PublishToStream("main", name+".stream", one, nats.Header{"Nats-Msg-Id", "k1"}))
	case "stream-refused":
		return natsAck(nats.PublishToStream("main", name+".stream", one, nats.Header{"Nats-Expected-Last-Sequence", "9"}))
	case "no-stream":
		return natsAck(nats.PublishToStream("main", name+".none", one))
	case "request":
		return natsReply(nats.Request("main", name+".echo", []byte("hé"), nats.Header{"X-Asked", "asked"}))
	case "nobody":
		return natsReply(nats.Request("main", name+".nobody", one))
	case "late":
		return natsReply(nats.RequestWith(nats.Options{Timeout: 200 * time.Millisecond}, "main", name+".silent", one))
	case "refused":
		return natsPublished(nats.Publish("main", "$SYS.no", one))
	case "nowhere", "down":
		return natsPublished(nats.Publish(question, name+".heard", one))
	case "large":
		return natsPublished(nats.Publish("main", name+".heard", make([]byte, 1_500_000)))
	}
	return "no such question"
}

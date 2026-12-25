//go:build !wasip1 || tinygo

package redis

// Redis on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_redis"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func hostError(e connect.ConnectError) error {
	switch e.Tag() {
	case connect.ConnectError_NotAllowed:
		return connectError(NotAllowed, e.NotAllowed())
	case connect.ConnectError_Unavailable:
		return connectError(Unavailable, e.Unavailable())
	case connect.ConnectError_Timeout:
		return connectError(Timeout, "")
	case connect.ConnectError_TooLarge:
		return connectError(TooLarge, "")
	}
	return connectError(UnknownOutcome, e.UnknownOutcome())
}

func hostOptions(ms uint32) host.Options {
	if ms == 0 {
		return host.Options{TimeoutMs: wit.None[uint32]()}
	}
	return host.Options{TimeoutMs: wit.Some[uint32](ms)}
}

func fromReply(r host.Reply) any {
	nodes := make([]node, 0, len(r.Nodes))
	for _, n := range r.Nodes {
		out := node{children: -1}
		switch n.Tag() {
		case host.Node_Status:
			out.value = Status(n.Status())
		case host.Node_Integer:
			out.value = n.Integer()
		case host.Node_Double:
			out.value = n.Double()
		case host.Node_Boolean:
			out.value = n.Boolean()
		case host.Node_Bulk:
			out.value = append([]byte{}, n.Bulk()...)
		case host.Node_Array:
			out.children = int(n.Array())
		case host.Node_Map:
			out.children, out.pairs = 2*int(n.Map()), true
		case host.Node_Error:
			out.value = ReplyError(n.Error())
		}
		nodes = append(nodes, out)
	}
	return tree(nodes)
}

func hostCommand(ms uint32, binding string, args [][]byte) (any, error) {
	r := host.Command(binding, args, hostOptions(ms))
	if !r.IsErr() {
		return fromReply(r.Ok()), nil
	}
	e := r.Err()
	if e.Tag() == host.Error_Server {
		name := ""
		if len(args) > 0 {
			name = string(args[0])
		}
		return nil, serverError(name, e.Server())
	}
	return nil, hostError(e.Connect())
}

func fromReplies(r wit.Result[[]wit.Result[host.Reply, string], connect.ConnectError]) ([]any, error) {
	if r.IsErr() {
		return nil, hostError(r.Err())
	}
	var out []any
	for _, one := range r.Ok() {
		if one.IsErr() {
			out = append(out, ReplyError(one.Err()))
		} else {
			out = append(out, fromReply(one.Ok()))
		}
	}
	return out, nil
}

func hostPipeline(ms uint32, binding string, commands [][][]byte) ([]any, error) {
	return fromReplies(host.Pipeline(binding, commands, hostOptions(ms)))
}

func hostAtomic(ms uint32, binding string, commands [][][]byte) ([]any, error) {
	return fromReplies(host.Atomic(binding, commands, hostOptions(ms)))
}

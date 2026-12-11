# Chat room, in standard Go

The [Go chat room](../go-chat-room), built with standard Go (not TinyGo)
through [componentize-go](https://github.com/bytecodealliance/componentize-go):
the same source, unchanged, on the same [Go SDK](../../sdks/go). It passes
the same end-to-end tests as the Rust room
(`crates/wasmkeep-server/tests/chat.rs`).

```bash
examples/go-std-chat-room/build.sh   # writes examples/go-std-chat-room/chat_room.wasm (see build.sh for the tools)
cargo run -p wasmkeep-cli -- serve --actor chat=examples/go-std-chat-room/chat_room.wasm
```

In another terminal, connect two WebSocket clients to
`ws://localhost:8080/actor/chat/lobby`.

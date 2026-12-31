# Chat room

Each actor name is one room. A WebSocket gets the last 20 messages, then everything
said; the room hibernates while people stay connected, and its last 100 messages are
in SQLite. A message that could not be stored is shown to nobody. The rooms in the other languages do the same and pass the same tests
(`crates/wasmkeep-server/tests/chat.rs`).

```bash
(cd examples/chat-room && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve --actor chat=examples/chat-room/target/wasm32-wasip2/release/chat_room.wasm
```

In another terminal:

```bash
curl -d 'hello' localhost:8080/actor/chat/lobby    # say something
curl localhost:8080/actor/chat/lobby               # the recent messages
```

`sent` means the message is in the room's database and was shown to everyone. It is a plain
write: if the node dies, the last messages may be lost. To promise more, insert with
`exec_durable` ([what saved means](../../docs/build/what-saved-means.md)).

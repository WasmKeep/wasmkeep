# Todo front, in C

The JSON API of the [Rust todo front](../todo-front) as a C front
(`wasmkeep_front.h`), over the same `todos` class,
built from [`examples/todo-front/todos`](../todo-front/todos). Sign-in, name
checks and error answers follow the same rules; see
[what to copy](../todo-front/README.md#what-to-copy-and-what-not).

[`build.sh`](build.sh) needs clang for `wasm32-wasip2` (wasi-sdk) and `wit-bindgen`,
as [the C counter](../c-counter) does.
With the [project file](wasmkeep.toml) ([reference](../../docs/reference/project-file.md)),
from this directory:

```bash
printf 'TOKENS=alice:%s\n' "$(openssl rand -hex 32)" > .env.local
chmod 600 .env.local
cargo run -p wasmkeep-cli -- dev        # builds front.wasm and the todos class, serves both
```

`wasmkeep deploy --bucket ...` deploys the same file. In another terminal:

```bash
token=$(sed -n 's/^TOKENS=alice://p' .env.local)
curl -H "Authorization: Bearer $token" -d 'buy milk' localhost:8080/api/todos   # {"id":1}
curl -H "Authorization: Bearer $token" localhost:8080/api/todos                 # [{"id":1,"text":"buy milk"}]
curl -H "Authorization: Bearer $token" localhost:8080/api/team                  # {"alice":1}: wk_call_many
websocat -H "Authorization: Bearer $token" ws://localhost:8080/api/live          # {"count":1}, then each change
```

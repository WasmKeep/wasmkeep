# docs/build/react.md: the finished app, examples/react-todos, copied as the
# page says, installed, tested, run with `wasmkeep dev` and Vite side by side,
# deployed to moto with its assets, and served by one node. The code that the
# page shows is the app's: scripts/test_readme_commands.py.
# Sourced by scripts/test-tutorials.sh after lib.sh, from the repository's
# root, which stands for the reader's machine.
#
# Differences from a reader's run: `wasmkeep` is the one built from the
# clone, and what the page gets from a release comes from the clone too: the
# app, the room's classes, and `@wasmkeep/sdk@<version>`, as `npm install` of a
# path does (run `npm ci` in sdks/typescript first). Not run: the page in a
# browser (curl asks for the same files and the same API).

need cargo curl awk timeout sed node npm
node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a > 22 || (a === 22 && b >= 12) ? 0 : 1)' \
  || skip "Node.js 22.12 or later is needed"
if command -v uvx >/dev/null 2>&1; then moto_block=moto-uvx
elif command -v moto_server >/dev/null 2>&1; then moto_block=moto-pip
else skip "no local S3 store: install uv (for uvx) or moto[server]==5.2.5 (moto_server)"
fi
root=$PWD
sdk=$root/sdks/typescript
[ -d "$sdk/node_modules" ] || skip "run npm ci in sdks/typescript first"

ports_free 8080 9000 5173
work=$root/.wasmkeep/react-tutorial
rm -rf "$work"
mkdir -p "$work"
cd "$work"
# The page changes directory (into react-todos).
TUTORIAL=$root/$TUTORIAL
app=$work/react-todos

# The page installs the SDK from npm; here it comes from the clone.
npm() {
  local args=() arg
  for arg in "$@"; do args+=("${arg/@wasmkeep\/sdk@[0-9]*.[0-9]*.[0-9]*/file:$sdk}"); done
  command npm "${args[@]}"
}

# Whatever the page started, stopped by the pids it saved (never by name).
stop_all() {
  local pid
  for pid in "$app"/*.pid; do
    [ -f "$pid" ] || continue
    case $pid in
      */moto.pid) kill "$(cat "$pid")" 2>/dev/null || true ;;
      *) kill -9 "$(cat "$pid")" 2>/dev/null || true ;;
    esac
  done
  wait 2>/dev/null || true
}
show_logs() {
  local log
  for log in "$app"/*.log; do
    [ -f "$log" ] || continue
    echo "--- last lines of $log"; tail -n 40 "$log"
  done
}
trap stop_all EXIT
trap 'exit 143' TERM
on_fail show_logs

# The two archives that the page downloads, made from the clone.
curl() {
  local url=${!#}
  case $url in
    https://github.com/WasmKeep/wasmkeep/archive/refs/tags/v"$version".tar.gz)
      (cd "$root" && git ls-files -z examples/react-todos |
        tar cz --null --transform "s,^,wasmkeep-$version/," -T -) ;;
    https://github.com/WasmKeep/wasmkeep/releases/download/v"$version"/wasmkeep-components-"$version".tar.gz)
      tar cz -C "$work" "wasmkeep-components-$version" ;;
    https://*) fail "the page asks for $url" ;;
    *) command curl "$@" ;;
  esac
}

# 1. The server, from the clone.
(cd "$root" && cargo build --release -p wasmkeep-cli) >&2
export PATH="$root/target/release:$PATH"
run tools
expect_status 0
expect '^wasmkeep [0-9]'

version=$(wasmkeep --version | cut -d' ' -f2)

# 2. The app, and the room's classes.
run get
expect_status 0
[ "$PWD" = "$app" ] || fail "the page did not cd into react-todos"
[ "$(git -C "$root" ls-files examples/react-todos | wc -l)" = "$(find . -type f | wc -l)" ] \
  || fail "the copy is not the whole app"
run install
expect_status 0
grep -q '"@wasmkeep/sdk": "file:../../sdks' package.json && fail "the app still asks for the SDK beside it"
mkdir "$work/wasmkeep-components-$version"
for part in examples/patterns/big-room:patterns_big_room:big-room examples/sharded-kv/directory:sharded_kv_directory:directory; do
  IFS=: read -r dir built name <<<"$part"
  (cd "$root/$dir" && cargo build --release --target wasm32-wasip2 --locked) >&2
  cp "$root/$dir/target/wasm32-wasip2/release/$built.wasm" "$work/wasmkeep-components-$version/$name.wasm"
done
run components
expect_status 0
[ -s big-room.wasm ] && [ -s directory.wasm ] || fail "no classes of the room"

# 3. dev and Vite.
run dev
dev_log=$(sed 's/\x1b\[[0-9;]*m//g' dev.log)
for line in 'running the project file app=acme/react-todos file=wasmkeep.toml' \
  'serving todos at http://127.0.0.1:8080/actor/todos/<name>/ \(access open\)'; do
  printf '%s\n' "$dev_log" | grep -Eq "$line" || fail "dev.log has no '$line'"
  echo "  ok: dev.log: $line"
done
run pages
[ "$OUT" = "$(printf '1\n1\n1\n{"id":1,"text":"buy milk","done":false}\n201\n{"todos":[{"id":1,"text":"buy milk","done":false}]}')" ] \
  || fail "pages: not the output the page shows"
echo "  ok: the page at 5173 and 8080, the actor through the proxy"
run live
[ "$OUT" = '"body":"changed"' ] || fail "live: not the output the page shows"
echo "  ok: the room was told of the change, through the front and the proxy"
run spa
[ "$OUT" = 404 ] || fail "a missing script is not a 404"
echo "  ok: a missing script is a 404"
run error
[ "$OUT" = "$(printf '{"v":1,"code":"todos.invalid_text","message":"Write 1 to 200 characters","details":{"max":200}}\n400')" ] \
  || fail "error: not the output the page shows"
echo "  ok: the typed error"
run stop-dev
ports_free 8080 5173
echo "  ok: dev and Vite stopped"

# 5. The app's own tests, in the copy.
run npm-test
expect_status 0

# 6. The bucket.
run "$moto_block"
run bucket
expect_status 0

# 7. Deploy and a node.
run deploy
expect_status 0
expect '^acme/react-todos from wasmkeep.toml, before switching:$'
expect '^  front: added$'
for class in directory edge pusher relay room; do expect "^  class $class: added \\(internal\\)\$"; done
expect '^  class todos: added \(open\)$'
expect '^  asset assets/index-[A-Za-z0-9_-]+\.js: [0-9]+ bytes, text/javascript;charset=utf-8$'
expect '^  asset assets/index-[A-Za-z0-9_-]+\.css: [0-9]+ bytes, text/css;charset=utf-8$'
expect '^  asset index.html: [0-9]+ bytes, text/html;charset=utf-8$'
expect '^  assets: added$'
expect '^acme/react-todos: version [0-9a-f]{16} is current \(deploy 1\)$'
run serve
run node-page
[ "$OUT" = "$(printf '1\ncache-control: public, max-age=0, must-revalidate\ncache-control: public, max-age=31536000, immutable\n{"id":1,"text":"deployed","done":false}\n201')" ] \
  || fail "node-page: not the output the page shows"
echo "  ok: the node serves the page, hashed files kept, the actor answers"

# 8. Clean up.
run cleanup
expect_status 0
[ "$PWD" = "$work" ] || fail "the cleanup did not leave react-todos"
[ ! -e react-todos ] || fail "react-todos is still there"
ports_free 8080 9000 5173
cd "$root"
rm -rf "$work"
echo "  ok: cleaned up"

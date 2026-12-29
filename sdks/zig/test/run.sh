#!/usr/bin/env bash
# Native unit tests of the Zig SDK's clients over the C SDK and a fake
# actors.call (sdks/zig/test/fake_call.c), and of the test kit. Needs only Zig 0.17.
#   ZIG="python -m ziglang" ./run.sh to use the pip package.
set -euo pipefail
cd "$(dirname "$0")"
ZIG=${ZIG:-zig}
C=../../c
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
$ZIG translate-c -lc -I "$C" "$C/wasmkeep.h" > "$out/wasmkeep_c.zig"
$ZIG test -lc -I "$C" fake_call.c "$C/wasmkeep_wire.c" "$C/wasmkeep_kv.c" "$C/wasmkeep_workflow.c" "$C/wasmkeep_patterns.c" "$C/wasmkeep_front.c" \
  --dep workflow -Mroot=workflow_test.zig \
  --dep wasmkeep_c -Mworkflow=../workflow.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig"
printf 'pub const text = @embedFile("helpers-0.27.0.txt");\n' > "$out/vectors.zig"
cp ../../../conformance/patterns/helpers-0.27.0.txt "$out/"
$ZIG test -lc -I "$C" fake_call.c "$C/wasmkeep_wire.c" "$C/wasmkeep_kv.c" "$C/wasmkeep_workflow.c" "$C/wasmkeep_patterns.c" "$C/wasmkeep_front.c" \
  --dep wasmkeep --dep vectors -Mroot=patterns_test.zig \
  --dep wasmkeep_c -Mwasmkeep=../wasmkeep.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig" -Mvectors="$out/vectors.zig"
$ZIG test -lc -I "$C" fake_call.c "$C/wasmkeep_wire.c" "$C/wasmkeep_kv.c" "$C/wasmkeep_db.c" \
  --dep wasmkeep -Mroot=db_test.zig \
  --dep wasmkeep_c -Mwasmkeep=../wasmkeep.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig"
printf 'pub const text = @embedFile("verify-vectors.txt");\n' > "$out/vectors.zig"
cp ../../../crates/wasmkeep-sdk/src/webhook/verify-vectors.txt "$out/"
$ZIG test -lc --dep wasmkeep --dep vectors -Mroot=webhook_test.zig \
  --dep wasmkeep_c -Mwasmkeep=../wasmkeep.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig" -Mvectors="$out/vectors.zig"
printf 'pub const text = @embedFile("fetch-vectors.txt");\n' > "$out/vectors.zig"
cp ../../../crates/wasmkeep-sdk/src/fetch-vectors.txt "$out/"
$ZIG test -lc --dep wasmkeep --dep vectors -Mroot=fetch_test.zig \
  --dep wasmkeep_c -Mwasmkeep=../wasmkeep.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig" -Mvectors="$out/vectors.zig"
$ZIG test -lc --dep wasmkeep -Mroot=s3_test.zig \
  --dep wasmkeep_c -Mwasmkeep=../wasmkeep.zig \
  -Mwasmkeep_c="$out/wasmkeep_c.zig"
# The test kit is for the machine, and asks a real `wasmkeep` where WASMKEEP_BIN names one.
printf 'pub const text = @embedFile("test-kit-story.txt");\n' > "$out/story.zig"
cp ../../test-kit-story.txt "$out/"
for program in /nowhere/wasmkeep "$PWD/../../test-kit-fake.py" ${WASMKEEP_BIN:+"$WASMKEEP_BIN"}; do
  WASMKEEP_BIN=$program $ZIG test --dep test_kit --dep story -Mroot=test_kit_test.zig \
    -Mtest_kit=../test_kit.zig -Mstory="$out/story.zig"
done

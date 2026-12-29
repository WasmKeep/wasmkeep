#!/bin/sh
# Tests of scripts/install.sh, without the network: a `curl` of its own gives it the files of
# releases made here. `sh scripts/test-install.sh` tries the binary alone, in a directory of
# its own, and is safe anywhere. In a container that nobody keeps, as root,
#
#   docker run --rm --network=none -v "$PWD":/src:ro debian:12-slim \
#     sh -c 'touch /disposable && sh /src/scripts/test-install.sh'
#
# it tries --server too, which makes a user and writes under /etc and /var/lib.
# The programs that it makes expand their own arguments, and `check` calls the functions.
# shellcheck disable=SC2016,SC2329
set -eu
here=$(cd "$(dirname "$0")" && pwd)
script=$here/install.sh
page=$here/../docs/deploy/single-node.md
t=$(mktemp -d)
trap 'rm -rf "$t"' EXIT
failed=0
arch=$(uname -m)

ok() { printf '  ok: %s\n' "$1"; }
bad() {
  printf 'FAILED: %s\n%s\n' "$1" "$(cat "$t/out")" >&2
  failed=1
}
check() { # what, then a command that is to succeed
  what=$1
  shift
  if "$@"; then ok "$what"; else bad "$what"; fi
}
said() { grep -qF -- "$1" "$t/out"; }

# ---- releases, and a curl that has them
release() { # version, [what its binary says]
  mkdir -p "$t/releases/$1"
  for a in x86_64 aarch64; do
    name=wasmkeep-$1-$a-unknown-linux-gnu
    mkdir -p "$t/make/$name"
    printf '#!/bin/sh\necho "wasmkeep %s"\n' "${2:-$1}" >"$t/make/$name/wasmkeep"
    chmod 755 "$t/make/$name/wasmkeep"
    tar -czf "$t/releases/$1/$name.tar.gz" -C "$t/make" "$name"
  done
  (cd "$t/releases/$1" && sha256sum -- *.tar.gz >SHA256SUMS && echo bundle >SHA256SUMS.sigstore.json)
}
release 0.9.0
release 0.10.0
release 0.11.0
release 0.12.0 0.11.0
release 0.13.0
echo more >>"$t/releases/0.13.0/wasmkeep-0.13.0-$arch-unknown-linux-gnu.tar.gz"
release 0.14.0
: >"$t/releases/0.14.0/SHA256SUMS"
# One whose binary is a link.
link=wasmkeep-0.16.0-$arch-unknown-linux-gnu
mkdir -p "$t/releases/0.16.0" "$t/make/$link"
ln -s /bin/true "$t/make/$link/wasmkeep"
tar -czf "$t/releases/0.16.0/$link.tar.gz" -C "$t/make" "$link"
(cd "$t/releases/0.16.0" && sha256sum -- *.tar.gz >SHA256SUMS)
# Its own version, for a run without --version.
own=$(sed -n 's/^version=//p' "$script")
release "$own"

mkdir -p "$t/bin" "$t/home"
cat >"$t/bin/curl" <<'CURL'
#!/bin/sh
for a in "$@"; do last=$a; done
echo "$last" >>"$T/asked"
while [ "$1" != --output ]; do shift; done
from=$T/releases/${last#https://github.com/WasmKeep/wasmkeep/releases/download/v}
[ -f "$from" ] || { echo "curl: (22) The requested URL returned error: 404" >&2; exit 22; }
case $CUT$last in
  yes*.tar.gz) head -c 50 "$from" >"$2"; echo "curl: (18) transfer closed" >&2; exit 18 ;;
esac
cp "$from" "$2"
CURL
chmod 755 "$t/bin/curl"
export T="$t" CUT=no HOME="$t/home"
PATH=$t/bin:$PATH
stub() { # name, script
  printf '#!/bin/sh\n%s\n' "$2" >"$t/bin/$1"
  chmod 755 "$t/bin/$1"
}

run() { # arguments of install.sh; its exit status is $status
  : >"$t/asked"
  status=0
  sh "$script" "$@" >"$t/out" 2>&1 </dev/null || status=$?
}
installs() { # what, the version that is there after it, arguments
  what=$1 want=$2
  shift 2
  run "$@"
  if [ "$status" = 0 ] && [ "$("$d/wasmkeep" --version)" = "wasmkeep $want" ] && alone; then ok "$what"; else bad "$what"; fi
}
refuses() { # what, what it says, arguments; and all is as it was
  what=$1 says=$2
  shift 2
  # Not the directory's own line: a stage that came and went changes its time.
  before=$(ls -lAi "$d")
  run "$@"
  if [ "$status" != 0 ] && said "$says" && [ "$before" = "$(ls -lAi "$d")" ]; then ok "$what"; else bad "$what"; fi
}
alone() { [ "$(ls -A "$d")" = wasmkeep ]; }
asked_nothing() { [ ! -s "$t/asked" ]; }

# While the first rename waits, another installer dies just after staging.
# A leftover from an earlier install must also stay untouched.
d=$t/race
mkdir "$d"
echo leftover >"$d/wasmkeep.new"
export INSTALL_SCRIPT REAL_MV REAL_INSTALL
INSTALL_SCRIPT="$script" REAL_MV="$(command -v mv)" REAL_INSTALL="$(command -v install)"
stub install '
"$REAL_INSTALL" "$@" || exit 1
if [ "${INTERRUPT:-}" = yes ]; then
  for file do stage=$file; done
  echo "$stage" >"$T/interrupted"
  kill -KILL "$PPID"
fi'
stub mv '
TMPDIR=$T INTERRUPT=yes sh "$INSTALL_SCRIPT" --version 0.10.0 --dir "$T/race" >"$T/other" 2>&1 || :
exec "$REAL_MV" "$@"'
run --version 0.11.0 --dir "$d"
check "the first installer publishes its own checked binary" [ "$status:$("$d/wasmkeep" --version)" = "0:wasmkeep 0.11.0" ]
check "a previous staging file stays untouched" grep -qx leftover "$d/wasmkeep.new"
check "the interrupted install had a stage of its own" test -f "$(cat "$t/interrupted")"
rm "$t/bin/install" "$t/bin/mv"
check "the interrupted stage was not used" grep -qF 'wasmkeep 0.10.0' "$(cat "$t/interrupted")"

# A newer installer finishes while this one is still staging.
d=$t/newer
mkdir "$d"
stub install '
"$REAL_INSTALL" "$@" || exit 1
if [ "${OTHER:-}" != yes ]; then
  OTHER=yes sh "$INSTALL_SCRIPT" --version 0.11.0 --dir "$T/newer" >"$T/other" 2>&1
fi'
run --version 0.10.0 --dir "$d"
check "the target is checked again under the lock" said "newer than 0.10.0"
check "the newer installer wins" [ "$("$d/wasmkeep" --version)" = "wasmkeep 0.11.0" ]
check "a refusal leaves no stage or lock" alone
rm "$t/bin/install"

d=$t/locked
mkdir "$d" "$d/wasmkeep.lock"
refuses "a competing installer cannot publish or release the lock" "cannot lock" --version 0.11.0 --dir "$d"

d=$t/damaged
mkdir "$d"
stub install '
"$REAL_INSTALL" "$@" || exit 1
for file do stage=$file; done
echo "# changed" >>"$stage"'
refuses "a different file with the right version" "differs from the download" --version 0.11.0 --dir "$d"
rm "$t/bin/install"

echo "the binary alone, as $(id -un)"
d=$t/there
check "the script is whole: every version in it is $own" [ "$(grep -c "^version=$own\$" "$script")" = 1 ]
installs "a first one, in a directory that was not there" "0.10.0" --version 0.10.0 --dir "$d"
check "it says that nobody checked who built it" said "that needs cosign 3"
installs "a second run changes nothing" "0.10.0" --version v0.10.0 --dir "$d"
check "and downloads nothing" asked_nothing
installs "a newer one" "0.11.0" --version 0.11.0 --dir "$d"
check "it says in whose place" said "in place of 0.10.0"
refuses "an older one over a newer one" "is 0.11.0, newer than 0.9.0" --version 0.9.0 --dir "$d"
check "which it knows before it downloads" asked_nothing
refuses "0.10 is not newer than 0.11, nor 0.9" "newer than 0.10.0" --version 0.10.0 --dir "$d"
CUT=yes
refuses "a download that is cut" "the download of wasmkeep-$own-" --dir "$d"
CUT=no
refuses "a file that is not the release's" "the download is damaged or false" --version 0.13.0 --dir "$d"
refuses "sums without the file" "does not name wasmkeep-0.14.0" --version 0.14.0 --dir "$d"
refuses "a binary that is not that version" "it said '0.11.0'" --version 0.12.0 --dir "$d"
refuses "an archive with a link in it" "or a link: nothing was changed" --version 0.16.0 --dir "$d"
refuses "a version that was never released" "Is 0.15.0 a release?" --version 0.15.0 --dir "$d"
for v in 1.2 1.2.3.4 latest 1..2 ../../x 1.2.x ''; do
  refuses "'$v' is no version" "is not a version" --version "$v" --dir "$d"
done
refuses "an unknown word" "unknown: --sever" --sever

refuses "same version still needs cosign" "needs cosign 3" --require-signature --version 0.11.0 --dir "$d"
refuses "no cosign, and a signature is required" "needs cosign 3, and none is here" --require-signature --dir "$d"
stub cosign 'echo "GitVersion:    v2.4.1"'
refuses "nor does cosign 2 do" "needs cosign 3, and v2.4.1 is here" --require-signature --dir "$d"
check "which it knows before it downloads" asked_nothing
rm -rf "$d"
installs "cosign 2 is not asked" "0.11.0" --version 0.11.0 --dir "$d"
check "and that is said" said "that needs cosign 3"
stub cosign '[ "$1" = version ] && { echo "GitVersion:    v3.0.2"; exit; }; echo "$@" >"$T/cosign"'
rm -rf "$d"
installs "cosign 3 checks the signature" "0.11.0" --version 0.11.0 --dir "$d"
check "and that is said" said "its signature says"
rm -rf "$d"
installs "and that satisfies --require-signature" "0.11.0" --require-signature --version 0.11.0 --dir "$d"
check "for this tag" grep -q -- "refs/tags/v0.11.0 .*token.actions.githubusercontent.com .*SHA256SUMS\$" "$t/cosign"
rm "$t/cosign"
installs "same version is checked" "0.11.0" --require-signature --version 0.11.0 --dir "$d"
check "cosign checked this release again" grep -q -- "refs/tags/v0.11.0 " "$t/cosign"
echo '# changed' >>"$d/wasmkeep"
refuses "another binary reporting the same version" "differs from the signed release" --require-signature --version 0.11.0 --dir "$d"
stub cosign '[ "$1" = version ] && { echo "GitVersion:    v3.0.2"; exit; }; echo "no matching signatures" >&2; exit 1'
refuses "bad signature with the same version" "the signature of the release is not right" --require-signature --version 0.11.0 --dir "$d"
refuses "a signature that is not right" "the signature of the release is not right" --dir "$d"
rm "$t/bin/cosign"

stub getconf 'exit 1'
refuses "a system without glibc" "no glibc" --dir "$d"
stub getconf 'echo "glibc 2.17"'
refuses "an old glibc" "glibc 2.17 is too old" --dir "$d"
rm "$t/bin/getconf"
stub uname '[ "$1" = -s ] && echo Linux || echo riscv64'
refuses "another processor" "no binary for riscv64" --dir "$d"
stub uname '[ "$1" = -s ] && echo Linux || echo arm64'
run --version 0.11.0 --dir "$t/arm"
check "arm64 is aarch64" grep -q aarch64-unknown "$t/asked"
stub uname 'echo Darwin'
refuses "a Mac" "for Linux only" --dir "$d"
rm "$t/bin/uname"

rm "$d/wasmkeep"
ln -s /bin/true "$d/wasmkeep"
refuses "a link in its place" "is a link or no file" --dir "$d"
rm "$d/wasmkeep"
echo text >"$d/wasmkeep"
refuses "another file in its place" "does not say its version" --dir "$d"
rm -rf "$d"
mkdir "$d"

# A script that is cut on its way (`curl | sh`) does nothing, wherever.
size=$(wc -c <"$script")
at=$((size - 40))
while [ "$at" -lt "$size" ]; do
  head -c "$at" "$script" >"$t/cut.sh"
  : >"$t/asked"
  sh "$t/cut.sh" --dir "$d" >"$t/out" 2>&1 </dev/null || true
  if ! asked_nothing || [ -n "$(ls -A "$d")" ]; then bad "a script cut at $at of $size"; fi
  # The last byte is the end of the line.
  at=$((at + 1))
  [ "$at" != $((size - 1)) ] || break
done
ok "a script that was cut does nothing"

awk '/^```ini$/ && !done { on = 1; next } /^```$/ { if (on) done = 1; on = 0 } on' "$page" >"$t/unit"
sh "$script" --unit >"$t/out"
check "the unit is the page's" [ "$(cat "$t/unit")" = "$(cat "$t/out")" ]

if [ "$(id -u)" != 0 ] || [ ! -e /disposable ]; then
  echo "not tried: --server (as root, in a container with a file /disposable)"
  exit "$failed"
fi

echo "--server"
d=/usr/local/bin
unit=/etc/systemd/system/wasmkeep.service
home=/var/lib/wasmkeep
mkdir -p "${unit%/*}"
all() {
  stat -c '%n %U:%G %a %i %Y' "$unit" "$d/wasmkeep" "$home" "$home"/* "$home"/app/* 2>/dev/null || true
}
# shellcheck disable=SC2317  # called by its name, through a variable
is() { [ "$(stat -c '%U:%G %a' "$1")" = "$2" ]; }
if ! command -v systemctl >/dev/null; then
  run --server --yes
  check "without systemd" said "needs systemd"
fi
stub systemctl 'echo "$@" >>"$T/systemctl"'
run --server --version 0.10.0
check "nobody to ask: refused" said "run it again with --yes"
check "and nothing changed" [ -z "$(all)" ]
check "nor a user made" sh -c '! id wasmkeep >/dev/null 2>&1'
run --server --version 0.10.0 --dir /opt
check "no --dir with it" said "--dir does not go with --server"
CUT=yes
run --server --yes --version 0.10.0
CUT=no
check "a cut download: nothing changed" [ -z "$(all)" ]
check "nor a user made" sh -c '! id wasmkeep >/dev/null 2>&1'

# Its parent is there already, and not root's alone.
# shellcheck disable=SC2317  # called by its name, through a variable
no_user() { ! id wasmkeep >/dev/null 2>&1; }
mkdir "$home"
for rights in "daemon 755" "root 775" "root 757" "root 1777" "root 2775"; do
  chown "${rights% *}" "$home"
  chmod "${rights#* }" "$home"
  run --server --yes --version 0.10.0
  check "$home with '$rights' is refused" [ "$status" != 0 ]
  check "and nothing changed" sh -c '[ -z "$(ls -A /var/lib/wasmkeep)" ] && [ ! -e /usr/local/bin/wasmkeep ]'
  check "nor a user made" no_user
done
rmdir "$home"

# It ends in the middle: the unit cannot be written.
real=$(command -v install)
stub install "case \$* in *wasmkeep.service*) echo 'install: no space left' >&2; exit 1 ;; esac; exec $real \"\$@\""
run --server --yes --version 0.10.0
rm "$t/bin/install"
check "a step that fails ends it" [ "$status" != 0 ]
check "without half a unit" [ ! -e "$unit" ]
middle=$(all)
run --server --yes --require-signature --version 0.10.0
check "the same server binary still needs cosign" said "needs cosign 3"
check "nothing provisioned without a signature" [ "$status" != 0 ] && check "still no unit" [ ! -e "$unit" ]
run --server --yes --version 0.10.0
check "the next run goes on" [ "$status" = 0 ]
check "and changes nothing of the first" [ "$middle" = "$(all | grep -v "^$unit ")" ]
check "the binary" is "$d/wasmkeep" "root:root 755"
check "the app's directory" is "$home/app" "root:root 755"
check "the data" is "$home/data" "wasmkeep:wasmkeep 700"
check "the cache" is "$home/cache" "wasmkeep:wasmkeep 700"
check "the unit" is "$unit" "root:root 644"
check "the unit is the page's" [ "$(cat "$t/unit")" = "$(cat "$unit")" ]
check "a user without a shell" sh -c 'grep "^wasmkeep:" /etc/passwd | grep -q "nologin$"'
check "nothing is started or enabled" sh -c '! grep -qE "start|enable" "$T/systemctl" 2>/dev/null'
check "it says what is next" said "copy wasmkeep.toml"
check "no other file is left" [ ! -e "$d/wasmkeep.new" -a ! -e "$unit.new" ]

before=$(all)
run --server --version 0.10.0
check "a second run has nothing to do, and asks nothing" said "none: all of it is there"
check "and changes nothing" [ "$before" = "$(all)" ]

touch "$home/app/wasmkeep.toml"
echo '# mine' >>"$unit"
chmod 755 "$home/data"
kept=$(all | grep -v "^$d")
run --server --yes --version 0.11.0
check "a newer binary" [ "$("$d/wasmkeep" --version)" = "wasmkeep 0.11.0" ]
check "a unit and rights that were changed stay" [ "$kept" = "$(all | grep -v "^$d")" ]
check "it says so of the unit" said "$unit is not the one of this version"
check "and of the directory" said "$home/data is there with 'wasmkeep 755'"
check "the service is the reader's to restart" said "sudo systemctl restart wasmkeep"
run --server --yes --version 0.10.0
check "an older one over it is refused" said "newer than 0.10.0"
sed -i '/^wasmkeep:/s#:[^:]*$#:/bin/sh#' /etc/passwd
run --server --version 0.11.0
check "a user who can log in is said" said "with the shell '/bin/sh'"
run --server --version 0.11.0
check "with an app there: how to start it" said "sudo systemctl enable --now wasmkeep"

# At a terminal, where this system has a way to make one.
if command -v script >/dev/null; then
  rm "$d/wasmkeep"
  before=$(all)
  { sleep 1; echo n; } | script -qec "sh $script --server --version 0.11.0" /dev/null >"$t/out" 2>&1 || true
  check "it asks, and 'n' changes nothing" said "nothing was changed"
  check "nothing" [ "$before" = "$(all)" ]
  { sleep 1; echo y; } | script -qec "sh $script --server --version 0.11.0" /dev/null >"$t/out" 2>&1
  check "'y' takes the steps" [ "$("$d/wasmkeep" --version)" = "wasmkeep 0.11.0" ]
fi
exit "$failed"

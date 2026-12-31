#!/bin/sh
# Installs WasmKeep on Linux: one file, `wasmkeep`, of a release on GitHub.
#
#   sh install.sh [--version X.Y.Z] [--dir DIR] [--require-signature]
#   sh install.sh --server [--version X.Y.Z] [--yes] [--require-signature]
#
# Run it as yourself, not as root: what needs root it asks `sudo` for, one command at a time,
# and the download and its checks are not among that.
#
# Without --server: the binary into ~/.local/bin (for root, /usr/local/bin), and nothing else.
#
# With --server, what docs/deploy/single-node.md has you do by hand:
#
#   what                                        owner     mode
#   /usr/local/bin/wasmkeep                     root      0755  the binary
#   the user and group `wasmkeep`                               a system user without a shell
#   /var/lib/wasmkeep, /var/lib/wasmkeep/app    root      0755  your app: the service reads it
#   /var/lib/wasmkeep/data, .../cache           wasmkeep  0700  the actors' databases; compiled code
#   /etc/systemd/system/wasmkeep.service        root      0644  the unit of that page
#
# It shows these steps, asks once, and says each command as it runs it, with `sudo` where you
# are not root. It starts nothing, restarts nothing, enables nothing, opens no port and takes
# no setting of yours: it ends with what to type for that.
#
# A second run takes the steps that are not done yet, so one that was cut goes on. What is
# there stays as it is: a user, a directory with other rights, a unit that you changed. It says
# so where that differs. One thing is refused: a /var/lib/wasmkeep that is not root's, or that
# others may write to, since its owner could put a link where root is about to write. Only the
# binary is replaced, by a newer one, in one step: a running
# service goes on with the old one until you restart it.
#
# Nothing is touched before the download is whole and its SHA-256 is the release's. That finds
# a damaged file, not a false one, since both come from one place; with cosign 3 on this
# machine the signature is checked too, which says who built it. It says which of the two it
# did; with --require-signature, for a server that a script sets up, it stops where it cannot
# check it. An older version over a newer one is refused.
#
# To take a server away: `systemctl disable --now wasmkeep`, delete the unit, the binary and the
# user (`userdel wasmkeep`), and, only if you want its data gone too, /var/lib/wasmkeep.
set -eu

# The release that this file belongs to (scripts/release_bump.py moves it).
version=0.30.0

releases=https://github.com/WasmKeep/wasmkeep/releases/download
identity=https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags
unit=/etc/systemd/system/wasmkeep.service
home=/var/lib/wasmkeep

say() { printf '%s\n' "$*"; }
refuse() {
  printf 'install.sh: %s\n' "$*" >&2
  exit 1
}

# The unit of docs/deploy/single-node.md, to the letter (scripts/test-install.sh compares).
unit_text() {
  cat <<'UNIT'
[Unit]
Description=WasmKeep
After=network-online.target
Wants=network-online.target

[Service]
User=wasmkeep
Group=wasmkeep
ExecStart=/usr/local/bin/wasmkeep serve \
  --project /var/lib/wasmkeep/app \
  --data-dir /var/lib/wasmkeep/data \
  --cache-dir /var/lib/wasmkeep/cache \
  --listen 127.0.0.1:8080
Environment=RUST_LOG=info
Restart=on-failure
# Files the service creates (databases, scratch copies, cache) are its own.
UMask=0077
# SIGTERM: in-flight requests get up to 10 s, then actors finish their
# queued events (up to 10 s more) and, with a bucket, hand over. Give it room.
TimeoutStopSec=35
LimitNOFILE=65536
# Hardening. Do not add MemoryDenyWriteExecute (Wasmtime maps compiled code
# executable) or a LimitAS (the instance pool reserves a lot of virtual
# address space up front; it is not resident memory).
NoNewPrivileges=yes
# No capabilities: listen on a port above 1024 (behind the proxy below).
CapabilityBoundingSet=
# The file system read-only but for the data and cache directories.
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ReadWritePaths=/var/lib/wasmkeep/data /var/lib/wasmkeep/cache
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectKernelLogs=yes
ProtectControlGroups=yes
ProtectClock=yes
ProtectHostname=yes
RestrictNamespaces=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
# IPv4 and IPv6 for clients, peers and the bucket; Unix sockets for the
# journal and name resolution.
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6
SystemCallArchitectures=native
SystemCallFilter=@system-service

[Install]
WantedBy=multi-user.target
UNIT
}

# "1.2.3" is older than "1.10.0": no `sort -V`, which not every system has.
older() {
  awk -v a="$1" -v b="$2" 'BEGIN {
    split(a, x, "."); split(b, y, ".")
    for (i = 1; i <= 3; i++) if (x[i] + 0 != y[i] + 0) exit !(x[i] + 0 < y[i] + 0)
    exit 1
  }'
}

# What `wasmkeep --version` says of a file, without what a build of one's own adds to it.
version_of() { "$1" --version 2>/dev/null | awk 'NR == 1 && $1 == "wasmkeep" { print $2 }'; }

is_root() { [ "$(id -u)" = 0 ]; }

# Says a command and runs it, as root.
as_root() {
  if is_root; then
    say "  $*" >&2
    "$@"
  else
    say "  sudo $*" >&2
    sudo "$@"
  fi
}

check_machine() {
  [ "$(uname -s)" = Linux ] || refuse "there is a binary for Linux only. On macOS: https://docs.wasmkeep.dev/deploy/toolchain.html#on-macos"
  case $(uname -m) in
    x86_64 | amd64) arch=x86_64 ;;
    aarch64 | arm64) arch=aarch64 ;;
    *) refuse "there is no binary for $(uname -m), only for x86_64 and aarch64: build it from source" ;;
  esac
  missing=
  for tool in curl tar gzip sha256sum awk mktemp install; do
    command -v "$tool" >/dev/null 2>&1 || missing="$missing $tool"
  done
  [ -z "$missing" ] || refuse "this machine lacks:$missing. Install them with your system's packages, and run this again"
  glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null | awk '{ print $2 }') || glibc=
  [ -n "$glibc" ] || refuse "this system has no glibc (Alpine has none), which the binary needs: use the container image, or build it from source"
  ! older "$glibc" 2.28 || refuse "glibc $glibc is too old: the binary needs 2.28 or later (Debian 10, Ubuntu 20.04, RHEL 8)"
}

# Whether the binary at $to is to be replaced. Refused before anything is downloaded.
check_target() {
  if [ -L "$to" ] || { [ -e "$to" ] && [ ! -f "$to" ]; }; then
    refuse "$to is a link or no file: it is left alone. Take it away, or give --dir"
  fi
  [ -e "$to" ] || return 0
  there=$(version_of "$to") || there=
  [ -n "$there" ] || refuse "$to is there and does not say its version: it is left alone. Take it away, or give --dir"
  # A build of one's own is "0.21.0+abc": it is as old as its number.
  if older "$version" "${there%%[+-]*}"; then
    refuse "$to is $there, newer than $version: an older one may not read what it wrote. To go back all the same, delete it first"
  fi
  [ "$there" != "$version" ] || replace=false
}

fetch() {
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --tlsv1.2 \
    --retry 3 --output "$work/$1" "$releases/v$version/$1" \
    || refuse "the download of $1 failed, and nothing was changed. Is $version a release? https://github.com/WasmKeep/wasmkeep/releases"
}

download() {
  file=wasmkeep-$version-$arch-unknown-linux-gnu.tar.gz
  signed=false
  cosign=$(cosign version 2>/dev/null | awk '$1 == "GitVersion:" { print $2 }') || cosign=
  case $cosign in
    v[3-9].* | v[1-9][0-9]*.*) ;;
    *) ! $require || refuse "--require-signature needs cosign 3, and ${cosign:-none} is here: nothing was changed. https://docs.sigstore.dev/cosign/system_config/installation/" ;;
  esac
  say "downloading $file"
  fetch SHA256SUMS
  fetch "$file"
  case $cosign in
    v[3-9].* | v[1-9][0-9]*.*)
      fetch SHA256SUMS.sigstore.json
      cosign verify-blob --bundle "$work/SHA256SUMS.sigstore.json" \
        --certificate-identity "$identity/v$version" \
        --certificate-oidc-issuer https://token.actions.githubusercontent.com \
        "$work/SHA256SUMS" >/dev/null 2>"$work/cosign" || {
        cat "$work/cosign" >&2
        refuse "the signature of the release is not right: nothing was changed. Do not use these files"
      }
      signed=true
      ;;
  esac
  want=$(awk -v file="$file" '$2 == file { print $1 }' "$work/SHA256SUMS")
  got=$(sha256sum "$work/$file" | awk '{ print $1 }')
  [ -n "$want" ] || refuse "SHA256SUMS of $version does not name $file: nothing was changed"
  [ "$want" = "$got" ] || refuse "the SHA-256 of $file is $got, and the release says $want: the download is damaged or false, and nothing was changed"
  if $signed; then
    say "the SHA-256 is the release's, and its signature says that WasmKeep's release workflow built it"
  else
    say "the SHA-256 is the release's: the file is not damaged. Who built it was not checked: that needs cosign 3"
  fi
  tar -xzf "$work/$file" -C "$work" || refuse "$file cannot be unpacked: nothing was changed"
  new=$work/${file%.tar.gz}/wasmkeep
  if [ ! -f "$new" ] || [ -L "$new" ] || [ -L "${new%/*}" ]; then
    refuse "$file has no wasmkeep in it, or a link: nothing was changed"
  fi
}

# Puts $new at $to in one step: beside it first, asked for its version there, then renamed.
# "$@" is what runs a command: as_root, or nothing.
put_binary() {
  released=$(sha256sum <"$new") || refuse "cannot read $new"
  stage=$("$@" mktemp "$to.new.XXXXXXXX") || refuse "cannot stage beside $to"
  "$@" install -m 755 "$new" "$stage" || refuse "$stage cannot be written"
  staged=$(sha256sum <"$stage") || refuse "cannot read $stage"
  [ "$staged" = "$released" ] || refuse "the staged binary differs from the download: $to was not changed"
  said=$(version_of "$stage") || said=
  if [ "$said" != "$version" ]; then
    refuse "the new binary does not run here, or is not $version (it said '$said'): $to was not changed"
  fi
  # The target may have changed during the download. Serialize the final
  # version check and rename. Never break another installer's lock.
  "$@" mkdir "$to.lock" || refuse "cannot lock $to. If an installer died, remove $to.lock only after all installers have stopped"
  locked=true
  check_target
  if $replace; then
    "$@" mv -f "$stage" "$to"
    stage=
  else
    installed=$(sha256sum <"$to") || refuse "cannot read $to"
    [ "$installed" = "$released" ] || refuse "$to differs from the download of $version: nothing was changed"
    "$@" rm -f "$stage"
    stage=
  fi
  unlock "$@"
}

unlock() {
  # Give up ownership before removal so a signal cannot remove a successor's lock.
  locked=false
  "$@" rmdir "$to.lock"
}

cleanup() {
  if [ -n "$stage" ]; then "$@" rm -f "$stage"; fi
  if $locked; then unlock "$@"; fi
  rm -rf "$work"
}

ask() {
  $yes && return 0
  # Not standard input, which may be this script.
  if ! (: </dev/tty) 2>/dev/null; then
    refuse "there is no terminal to ask on: run it again with --yes to take these steps"
  fi
  printf '\nTake these steps? [y/N] ' >/dev/tty
  read -r answer </dev/tty || answer=
  case $answer in
    y | Y | yes | Yes) ;;
    *) refuse "nothing was changed" ;;
  esac
}

# A directory that is there stays; what the service would stumble over is said.
note_directory() { # path, owner, mode
  has=$(stat -c '%U %a' "$1")
  [ "$has" = "$2 $3" ] || say "  note: $1 is there with '$has' (owner, mode), not '$2 $3'. It is left as it is"
}

server() {
  command -v systemctl >/dev/null 2>&1 || refuse "--server needs systemd, and there is no systemctl here"
  command -v useradd >/dev/null 2>&1 || refuse "--server needs useradd"
  is_root || command -v sudo >/dev/null 2>&1 || refuse "--server changes what only root may, and there is no sudo here: run it as root"
  # Whether there is anything to do, and what: nothing yet.
  user=false dirs='' write_unit=false
  id wasmkeep >/dev/null 2>&1 || user=true
  for dir in "$home" "$home/app" "$home/data" "$home/cache"; do
    if [ -L "$dir" ] || { [ -e "$dir" ] && [ ! -d "$dir" ]; }; then
      refuse "$dir is a link or no directory: nothing was changed"
    fi
    [ -d "$dir" ] || dirs="$dirs $dir"
  done
  # Whoever may write there could swap a directory in it for a link, between a look at it and
  # what root does.
  if [ -d "$home" ]; then
    has=$(stat -c '%U %a' "$home")
    case $has in
      "root "*[2367] | "root "*[2367]?) refuse "$home is there and others than root may write to it ($has): nothing was changed. sudo chmod go-w $home, once you know why" ;;
      "root "*) ;;
      *) refuse "$home is there and not root's ($has): nothing was changed. See what it is first" ;;
    esac
  fi
  if [ -L "$unit" ] || { [ -e "$unit" ] && [ ! -f "$unit" ]; }; then
    refuse "$unit is a link or no file: nothing was changed"
  fi
  [ -e "$unit" ] || write_unit=true

  if $replace; then
    download
  fi
  say
  say "steps:"
  $user && say "- a system user and group, wasmkeep, without a shell"
  for dir in $dirs; do
    case $dir in
      */data | */cache) say "- $dir, for wasmkeep alone (0700)" ;;
      *) say "- $dir, root's (0755)" ;;
    esac
  done
  $replace && say "- $to, version $version${there:+ in place of $there}"
  $write_unit && say "- $unit, the service. It is not started"
  if ! $user && [ -z "$dirs" ] && ! $replace && ! $write_unit; then
    say "- none: all of it is there"
  else
    ask
    say
  fi

  if $user; then
    shell=/usr/sbin/nologin
    [ -x "$shell" ] || shell=/sbin/nologin
    as_root useradd --system --user-group --no-create-home --home-dir "$home" --shell "$shell" wasmkeep
  fi
  for dir in $dirs; do
    case $dir in
      */data | */cache) as_root install -d -m 0700 -o wasmkeep -g wasmkeep "$dir" ;;
      *) as_root install -d -m 0755 -o root -g root "$dir" ;;
    esac
  done
  if $replace; then
    [ -d "${to%/*}" ] || as_root install -d -m 0755 "${to%/*}"
    put_binary as_root
  fi
  if $write_unit; then
    unit_text >"$work/unit"
    stage=$(as_root mktemp "$unit.new.XXXXXXXX")
    as_root install -m 0644 -o root -g root "$work/unit" "$stage"
    as_root mv -f "$stage" "$unit"
    stage=
    # Where systemd runs: not while an image is built.
    if [ -d /run/systemd/system ]; then
      as_root systemctl daemon-reload
    fi
  fi

  shell=$(awk -F: '$1 == "wasmkeep" { print $7 }' /etc/passwd)
  case $shell in
    */nologin | */false) ;;
    *) say "  note: the user wasmkeep was there, with the shell '$shell': somebody may log in as it. It is left as it is" ;;
  esac
  note_directory "$home/app" root 755
  note_directory "$home/data" wasmkeep 700
  note_directory "$home/cache" wasmkeep 700
  [ "$(unit_text)" = "$(cat "$unit")" ] || say "  note: $unit is not the one of this version. It is left as it is: sh install.sh --unit prints this version's"
  say
  if [ -n "$there" ] && $replace; then
    say "wasmkeep $version is there. A service that runs goes on with $there until you type:"
    say "  sudo systemctl restart wasmkeep"
  elif [ -f "$home/app/wasmkeep.toml" ]; then
    say "wasmkeep $version is there, and an app in $home/app. To start it, now and at each boot:"
    say "  sudo systemctl enable --now wasmkeep"
  else
    say "wasmkeep $version is there. Next, from your project's directory (https://docs.wasmkeep.dev/deploy/single-node.html#2-copy-the-project):"
    say "copy wasmkeep.toml and the files it names to $home/app, then type"
    say "  sudo systemctl enable --now wasmkeep"
  fi
  $write_unit && say "It listens on 127.0.0.1:8080. Put a proxy in front, or let it serve HTTPS: https://docs.wasmkeep.dev/deploy/https.html"
  return 0
}

main() {
  dir='' mode=user yes=false require=false replace=true there='' work=''
  while [ $# -gt 0 ]; do
    case $1 in
      --version)
        [ $# -gt 1 ] || refuse "--version needs one, such as $version"
        version=${2#v}
        shift
        ;;
      --dir)
        [ $# -gt 1 ] || refuse "--dir needs a directory"
        dir=$2
        shift
        ;;
      --server) mode=server ;;
      --yes) yes=true ;;
      --require-signature) require=true ;;
      --unit)
        unit_text
        exit 0
        ;;
      -h | --help)
        say "sh install.sh [--version X.Y.Z] [--dir DIR]    the binary, into ~/.local/bin or DIR"
        say "sh install.sh --server [--version X.Y.Z] [--yes]    a server: the binary, a user, its directories and a systemd unit"
        say "sh install.sh --unit    prints that unit"
        say "--require-signature stops where cosign 3 cannot check who built it. Run it as yourself: it says where it needs root."
        say "What each does and leaves alone is at the top of the file."
        exit 0
        ;;
      *) refuse "unknown: $1 (--help lists what there is)" ;;
    esac
    shift
  done
  case $version in
    *[!0-9.]* | *.*.*.* | .* | *. | *..*) refuse "'$version' is not a version: X.Y.Z" ;;
    *.*.*) ;;
    *) refuse "'$version' is not a version: X.Y.Z" ;;
  esac
  [ "$mode" = user ] || [ -z "$dir" ] || refuse "--dir does not go with --server: the unit runs /usr/local/bin/wasmkeep"
  check_machine
  if [ "$mode" = server ] || { [ -z "$dir" ] && is_root; }; then
    dir=/usr/local/bin
  elif [ -z "$dir" ]; then
    dir=$HOME/.local/bin
  fi
  case $dir in
    /*) ;;
    *) dir=$PWD/$dir ;;
  esac
  to=$dir/wasmkeep
  check_target
  work=$(mktemp -d)
  stage='' locked=false
  if [ "$mode" = server ]; then
    trap 'cleanup as_root' EXIT
  else
    trap 'cleanup' EXIT
  fi
  trap 'exit 130' INT
  trap 'exit 143' TERM HUP

  if $require && ! $replace; then
    download
    installed=$(sha256sum <"$to") || refuse "cannot read $to"
    released=$(sha256sum <"$new") || refuse "cannot read $new"
    [ "$installed" = "$released" ] || refuse "$to differs from the signed release of $version: nothing was changed"
  fi
  if [ "$mode" = server ]; then
    server
    return
  fi
  if ! $replace; then
    say "wasmkeep $version is at $to already"
    return
  fi
  download
  mkdir -p "$dir" || refuse "$dir cannot be made"
  put_binary
  say "wasmkeep $version is at $to${there:+, in place of $there}"
  first=$(command -v wasmkeep 2>/dev/null) || first=
  case :$PATH: in
    *:"$dir":*)
      [ "$first" = "$to" ] || say "note: \`wasmkeep\` in this shell is another one, $first"
      ;;
    *)
      say "to find it, type this now, and put it in your shell's profile:"
      say "  export PATH=\"$dir:\$PATH\""
      ;;
  esac
}

# A script that was cut on its way does nothing: without its last word this is no command.
if true; then main "$@"; fi

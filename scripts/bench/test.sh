#!/usr/bin/env bash
# Checks which binaries run.sh runs with ZETA_BIN set, that the results
# name them, and that do.sh refuses it. A stand-in for Docker records the
# commands, so nothing is built or measured.
set -euo pipefail
cd "$(dirname "$0")/../.."
tmp=$(cd "$(mktemp -d)" && pwd)
trap 'rm -rf "$tmp"' EXIT

fail() {
  echo "scripts/bench/test.sh: $*" >&2
  [ ! -s "$tmp/log" ] || cat "$tmp/log" >&2
  exit 1
}

mkdir "$tmp/path" "$tmp/build"
printf '#!/bin/sh\necho "$*" >>"%s/log"\n' "$tmp" >"$tmp/path/docker"
printf '#!/bin/sh\n' >"$tmp/path/sleep"
chmod +x "$tmp/path/docker" "$tmp/path/sleep"
: >"$tmp/log"
repo=$PWD
# With a relative ZETA_BIN, which is relative to the caller's directory,
# and none of the caller's own benchmark settings. The home directory is
# $home if set, else one that does not hold $tmp.
run() {
  (cd "$tmp" && env -i PATH="$tmp/path:$PATH" HOME="${home:-/nonexistent}" ZETA_BIN=build "$repo/scripts/bench/run.sh" zeta1) >"$tmp/out" 2>&1
}

# An incomplete directory is refused before Docker is touched.
touch "$tmp/build/zeta-server" "$tmp/build/zeta-bench"
if run; then fail "ran without libfdb_c.so"; fi
grep -q "no libfdb_c.so" "$tmp/out" || fail "does not name the missing file: $(cat "$tmp/out")"
[ ! -s "$tmp/log" ] || fail "called docker with an incomplete ZETA_BIN"

# A complete one serves the server and the load generator; nothing is built.
touch "$tmp/build/libfdb_c.so"
run || fail "failed: $(cat "$tmp/out")"
for b in zeta-server zeta-bench; do
  grep -q -- "-v $tmp/build:/bin/zeta:ro .*/bin/zeta/$b" "$tmp/log" || fail "$b does not come from ZETA_BIN"
done
if grep -q "cargo build" "$tmp/log"; then fail "built this checkout"; fi

# The results name the directory, without the home directory's path, and
# the server's checksum, here that of an empty file.
grep -q -- "--build $tmp/build zeta-server:e3b0c44298fc " "$tmp/log" || fail "the results do not name the build"
echo other >"$tmp/build/zeta-server"
: >"$tmp/log"
home=$tmp run || fail "failed: $(cat "$tmp/out")"
grep -q -- "--build ~/build zeta-server:[0-9a-f]\{12\} " "$tmp/log" || fail "names the home directory"
if grep -q "zeta-server:e3b0c44298fc" "$tmp/log"; then fail "another server has the same name"; fi

# do.sh stops before it creates or contacts any server.
if ZETA_BIN="$tmp/build" scripts/bench/do.sh session zeta1 >"$tmp/out" 2>&1; then fail "do.sh took ZETA_BIN"; fi
grep -q "ZETA_BIN works only with" "$tmp/out" || fail "do.sh does not refuse ZETA_BIN: $(cat "$tmp/out")"

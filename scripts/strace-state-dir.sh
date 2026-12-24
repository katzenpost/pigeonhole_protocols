#!/bin/sh
# Runs the Rust state-directory tests under strace on Linux, and checks the calls that reach the
# held state directory: each open of a file through a directory descriptor is openat2 with
# RESOLVE_BENEATH and RESOLVE_NO_SYMLINKS, each stat through one does not follow a link, and
# none of them is given a name of more than one component.
set -eu
cd "$(dirname "$0")/../rust"
# The test binary, from cargo's JSON messages: its human output may be coloured, as in CI.
bin=$(cargo test --release --test katzenqt1_client_state_dir --no-run --message-format=json \
    | grep '"name":"katzenqt1_client_state_dir"' | grep -o '"executable":"[^"]*"' | tail -1 | cut -d'"' -f4)
[ -x "$bin" ] || { echo "no test binary: $bin"; exit 1; }
out=${TMPDIR:-/tmp}/strace-state-dir.txt
strace -f -qq -o "$out" -e trace=openat,openat2,statx,newfstatat,renameat,renameat2,unlinkat,mkdirat "$bin" --test-threads=1
fail=0
check() { # check <what> <grep pattern of offending lines>
    n=$(grep -cE "$2" "$out" || true)
    if [ "$n" -ne 0 ]; then echo "FAIL: $1 ($n):"; grep -E "$2" "$out" | head -5; fail=1; else echo "ok: $1"; fi
}
# A call relative to a directory descriptor, not to the working directory: its first argument is
# a number.
at='^[0-9]+ +(openat|openat2|statx|newfstatat|renameat|renameat2|unlinkat|mkdirat)\([0-9]+, '
echo "openat2 calls: $(grep -cE '^[0-9]+ +openat2\(' "$out" || true)"
grep -E '^[0-9]+ +openat2\(' "$out" | head -5
[ "$(grep -cE '^[0-9]+ +openat2\(' "$out" || true)" -gt 0 ] || { echo "FAIL: no openat2"; fail=1; }
for f in RESOLVE_BENEATH RESOLVE_NO_SYMLINKS O_NOFOLLOW; do
    n=$(grep -E '^[0-9]+ +openat2\(' "$out" | grep -cv "$f" || true)
    if [ "$n" -ne 0 ]; then echo "FAIL: openat2 without $f ($n)"; fail=1; else echo "ok: every openat2 has $f"; fi
done
# A file (not a directory: std's remove_dir_all, cleaning up after the tests, walks directories
# by openat) opened through a directory descriptor otherwise than by openat2.
n=$(grep -E '^[0-9]+ +openat\([0-9]+, ' "$out" | grep -cv 'O_DIRECTORY' || true)
if [ "$n" -ne 0 ]; then echo "FAIL: a file opened through a directory by openat ($n)"; fail=1; else echo "ok: no file opened through a directory by openat"; fi
n=$(grep -E '^[0-9]+ +(statx|newfstatat)\([0-9]+, "[^"]' "$out" | grep -cv 'AT_SYMLINK_NOFOLLOW' || true)
if [ "$n" -ne 0 ]; then echo "FAIL: a stat through a directory that follows a link ($n)"; fail=1; else echo "ok: every stat through a directory is AT_SYMLINK_NOFOLLOW"; fi
check "no name of more than one component through a directory" "$at\"[^\"]*/"
for c in openat2 statx newfstatat renameat renameat2 unlinkat mkdirat; do
    echo "$c through a directory: $(grep -cE "^[0-9]+ +$c\([0-9]+, " "$out" || true)"
done
echo "--- flags observed on openat2:"
grep -oE '^[0-9]+ +openat2\([0-9]+, "[^"]*", \{[^}]*\}' "$out" | sed -E 's/^[0-9]+ +openat2\([0-9]+, "[^"]*", //' | sort | uniq -c
echo "--- flags observed on stats through a directory:"
grep -E '^[0-9]+ +(statx|newfstatat)\([0-9]+, "[^"]' "$out" | grep -oE 'AT_[A-Z_|]+' | sort | uniq -c
exit $fail

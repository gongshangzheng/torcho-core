#!/bin/sh
set -eu

BIN="${TORCHO_CARGO_BIN:-/Volumes/LEGION_PSSD/toolchain/cargo/bin}"
HELPER="$BIN/cargo-window-lock"
SCRATCH="$(mktemp -d /var/tmp/cargo-window-lock-test.XXXXXX)"
LOCK="$SCRATCH/window.lock"
trap 'rm -rf "$SCRATCH"' EXIT INT TERM

export TORCHO_WINDOW_LOCK_PATH="$LOCK"

[ -x "$HELPER" ] || { echo "helper not installed at $HELPER" >&2; exit 1; }

wait_held() {
  pattern="${1:-lock is held}"
  i=0
  while [ "$i" -lt 50 ]; do
    "$HELPER" status >"$SCRATCH/status.txt" 2>/dev/null || true
    if grep -q "$pattern" "$SCRATCH/status.txt"; then
      return 0
    fi
    i=$((i + 1))
    sleep 0.1
  done
  echo "lock holder did not appear: $pattern" >&2
  return 1
}

echo "1. serialization, metadata, and waiting message"
"$HELPER" --label "holder-a" hold -- sh -c 'sleep 2' &
holder=$!
wait_held 'holder-a'
cat "$SCRATCH/status.txt"
grep -q '"pid"' "$LOCK"
grep -q 'holder-a' "$LOCK"
start=$(date +%s)
"$HELPER" --label "waiter-b" hold -- sh -c 'true' 2>"$SCRATCH/wait.err"
elapsed=$(( $(date +%s) - start ))
cat "$SCRATCH/wait.err"
grep -q 'waiting for' "$SCRATCH/wait.err"
grep -q 'holder-a' "$SCRATCH/wait.err"
[ "$elapsed" -ge 1 ] || { echo "expected the second holder to wait" >&2; exit 1; }
wait "$holder"

echo "2. crash releases the lock"
"$HELPER" --label "crash-holder" hold -- sleep 30 &
crasher=$!
wait_held 'crash-holder'
kill -9 "$crasher"
wait "$crasher" 2>/dev/null || true
for i in 1 2 3 4 5 6 7 8 9 10; do
  "$HELPER" status | grep -q 'lock is free' && break
  sleep 0.1
done
"$HELPER" status | grep -q 'lock is free'
"$HELPER" --label "after-crash" hold -- sh -c 'true'

echo "3. nested bypass does not deadlock"
"$HELPER" --label "outer" hold -- "$HELPER" --label "inner" hold -- sh -c 'test -n "$TORCHO_WINDOW_LOCK_BYPASS"'
TORCHO_WINDOW_LOCK_BYPASS=1 "$HELPER" --label "bypassed" hold -- sh -c 'true'

echo "4. installed proxies still dispatch to rustup and serialize"
"$BIN/cargo" --version
"$BIN/rustc" --version
"$HELPER" --label "proxy-blocker" hold -- sh -c 'sleep 2' &
blocker=$!
wait_held 'proxy-blocker'
"$BIN/cargo" --version 2>"$SCRATCH/cargo.wait.err" >/dev/null
cat "$SCRATCH/cargo.wait.err"
grep -q 'waiting for' "$SCRATCH/cargo.wait.err"
grep -q 'proxy-blocker' "$SCRATCH/cargo.wait.err"
wait "$blocker"

echo "all cargo-window-lock checks passed"

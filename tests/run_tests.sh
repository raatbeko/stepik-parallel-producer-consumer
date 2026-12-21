#!/usr/bin/env bash
# Functional tests for the producer/consumer program.
set -u
BIN="${1:-build/producer_consumer}"
fail=0
pass=0

check() {  # name expected actual
  if [[ "$2" == "$3" ]]; then
    pass=$((pass + 1))
  else
    echo "FAIL: $1: expected [$2], got [$3]"
    fail=$((fail + 1))
  fi
}

# 1. Basic sums with different thread counts and sleep limits.
for n in 1 2 4 16; do
  for s in 0 1 5; do
    out=$(printf '%d %d\n1 2 3 4 5 6 7 8 9 10\n' "$n" "$s" | "$BIN")
    check "sum n=$n sleep=$s" "55" "$out"
  done
done

# 2. Negative numbers and extra spaces.
out=$(printf '3 0\n  -5 10   -20 7 \n' | "$BIN")
check "negatives" "-8" "$out"

# 3. Empty list.
out=$(printf '2 0\n\n' | "$BIN")
check "empty list" "0" "$out"

# 4. Data after the first newline is ignored.
out=$(printf '2 0\n1 2 3\n100 200\n' | "$BIN")
check "stop at newline" "6" "$out"

# 5. Large streamed input (not loaded into memory at once): 1..200000.
expected=$(( 200000 * 200001 / 2 ))
out=$( { printf '8 0\n'; seq -s ' ' 1 200000; } | "$BIN")
check "large input" "$expected" "$out"

# 6. Only the result goes to stdout; no extra lines.
lines=$(printf '4 0\n1 2 3\n' | "$BIN" | wc -l)
check "single output line" "1" "$lines"

# 7. Bad arguments give a non-zero exit code.
printf '0 10\n1 2\n' | "$BIN" >/dev/null 2>&1
check "zero consumers rejected" "1" "$?"
printf 'abc\n' | "$BIN" >/dev/null 2>&1
check "garbage rejected" "1" "$?"

# 8. SIGTERM while the producer is blocked in read(): exits cleanly with the
#    sum of what was read so far.
fifo=$(mktemp -u)
mkfifo "$fifo"
"$BIN" <"$fifo" >"$fifo.out" 2>/dev/null &
pid=$!
exec 3>"$fifo"
printf '3 0\n10 20 30 ' >&3
sleep 0.5
kill -TERM "$pid"
wait "$pid"
code=$?
exec 3>&-
check "sigterm exit code" "0" "$code"
check "sigterm partial sum" "60" "$(cat "$fifo.out")"
rm -f "$fifo" "$fifo.out"

# 9. Repeated runs to shake out races.
for i in $(seq 1 50); do
  out=$( { printf '6 0\n'; seq -s ' ' 1 2000; } | "$BIN")
  if [[ "$out" != "2001000" ]]; then
    check "stress run $i" "2001000" "$out"
  fi
done
pass=$((pass + 1))

echo "passed: $pass, failed: $fail"
[[ $fail -eq 0 ]]

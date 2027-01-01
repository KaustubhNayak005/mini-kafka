#!/usr/bin/env bash
# Shows what mini-kafka does, using the real programs, and checks every step.
#
#   scripts/demo.sh [build folder]     (default: build/release)
#
# Uses a free port and a temporary folder, and removes both at the end.
set -euo pipefail
cd "$(dirname "$0")/.."

build="$(cd "${1:-build/release}" 2> /dev/null && pwd)" || {
  echo "no build folder '${1:-build/release}'; see CONTRIBUTING.md for how to build" >&2
  exit 2
}
for program in minikafka-server minikafka; do
  [ -x "$build/$program" ] || { echo "$build/$program is missing" >&2; exit 2; }
done

work="$(mktemp -d)"
server_pid=""
follower_pid=""
failures=0

cleanup() {
  for pid in $server_pid $follower_pid; do
    kill "$pid" 2> /dev/null || true
    wait "$pid" 2> /dev/null || true
  done
  rm -rf "$work"
}
trap cleanup EXIT

step() { printf '\n== %s\n' "$1"; }

check() { # check "what should be true" "expected" "actual"
  if [ "$2" = "$3" ]; then
    echo "PASS  $1"
  else
    echo "FAIL  $1"
    echo "      expected: $2"
    echo "      got:      $3"
    failures=$((failures + 1))
  fi
}

start_server() { # start_server PORT [FOLDER [OPTION...]], where port 0 picks a free one
  : > "$work/server.out"
  "$build/minikafka-server" --data-dir "$work/${2:-data}" --port "$1" "${@:3}" \
    > "$work/server.out" 2> "$work/server.err" &
  server_pid=$!
  for _ in $(seq 100); do
    port="$(sed -n 's/^listening on .*:\([0-9]*\)$/\1/p' "$work/server.out")"
    [ -n "$port" ] && return
    kill -0 "$server_pid" 2> /dev/null || break
    sleep 0.05
  done
  echo "the server did not start:" >&2
  cat "$work/server.err" >&2
  exit 1
}

mk() { "$build/minikafka" --port "$port" "$@"; }
count() { grep -c . || true; }

step "Start the broker and create a topic"
start_server 0
mk ping > /dev/null && echo "the broker answers on port $port"
mk topic create orders --partitions 3 --max-attempts 3 --retry-backoff-ms 50
check "the topic exists" 1 "$(mk topic list | grep -c '^orders')"

step "Send 1,000 orders"
seq -f 'order-%04g' 1000 > "$work/sent"
mk produce orders < "$work/sent"

step "Read 400 of them as the group 'billing', then stop"
mk consume orders --group billing --max-messages 400 --exit-when-idle 3000 > "$work/first" 2> /dev/null
check "read 400 messages" 400 "$(count < "$work/first")"

step "Start the consumer again: it continues where it stopped"
mk consume orders --group billing --exit-when-idle 700 > "$work/second" 2> /dev/null
check "read the other 600" 600 "$(count < "$work/second")"
sort "$work/first" "$work/second" > "$work/read"
check "all 1,000 arrived, none twice" "$(md5sum < "$work/sent")" "$(md5sum < "$work/read")"

step "One order always fails: it must not block the others"
printf '%s\n' good-1 good-2 BROKEN good-3 good-4 good-5 | mk produce orders
mk consume orders --group billing --fail-if-contains BROKEN --exit-when-idle 1000 > "$work/third" 2> "$work/third.err"
check "the five good ones came through" "good-1 good-2 good-3 good-4 good-5" \
  "$(grep -o 'good-[0-9]' "$work/third" | sort | tr '\n' ' ' | sed 's/ $//')"
mk consume orders.dlq --from-beginning --exit-when-idle 300 --details > "$work/dead" 2> /dev/null
check "the broken one is in orders.dlq after 3 attempts" "1 1" \
  "$(grep -c BROKEN "$work/dead" || true) $(grep -c 'x-attempts[=:] *3' "$work/dead" || true)"
sed 's/^/      /' "$work/dead"

step "Kill the broker with kill -9 while messages are being sent"
seq -f 'crash-%06.0f' 200000 > "$work/many"
saved_bytes() { du -sb "$work/data/topics/orders" | cut -f1; }
before="$(saved_bytes)"
mk produce orders < "$work/many" > "$work/produce.out" 2>&1 &
producer=$!
# Kill it once about a third has been saved, so that it is certainly busy.
while [ $(($(saved_bytes) - before)) -lt 3000000 ] && kill -0 "$producer" 2> /dev/null; do sleep 0.01; done
kill -0 "$producer" 2> /dev/null && busy=yes || busy=no
kill -9 "$server_pid"
wait "$server_pid" 2> /dev/null || true
server_pid=""
start_server "$port"
check "it was killed in the middle of the work, and is back" yes "$busy"
sed 's/^/      recovery: /' "$work/server.err"
wait "$producer" && produced=yes || produced=no
check "the producer reconnected and finished" yes "$produced"
mk consume orders --group billing --exit-when-idle 1000 > "$work/fourth" 2> /dev/null
check "all 200,000 different messages are there" 200000 "$(sort -u "$work/fourth" | comm -12 - "$work/many" | wc -l)"
echo "      saved twice because the answer got lost: $(($(count < "$work/fourth") - 200000))"

step "Where the group is now"
mk group describe billing orders

step "Stop the broker properly"
kill "$server_pid"
wait "$server_pid" && code=0 || code=$?
server_pid=""
check "it ended cleanly" 0 "$code"

step "Two brokers: the leader waits until its follower has each message"
start_server 0 leader --wait-for-followers 1
mk topic create safe --partitions 2
mk produce safe < "$work/sent" > /dev/null 2> "$work/refused" && refused=no || refused=yes
check "without a follower, nothing is accepted" yes "$refused"
sed 's/^/      /' "$work/refused"
"$build/minikafka-server" --data-dir "$work/copy" --port 0 --follow "127.0.0.1:$port" > /dev/null 2> "$work/copy.err" &
follower_pid=$!
# It takes a moment until the leader knows its follower.
for _ in $(seq 100); do
  mk produce safe < "$work/sent" > /dev/null 2>&1 && break
  sleep 0.1
done

step "The leader's disk is lost, and the follower takes over"
kill -9 "$server_pid" "$follower_pid"
wait "$server_pid" "$follower_pid" 2> /dev/null || true
server_pid="" follower_pid=""
rm -r "$work/leader"
start_server 0 copy
mk consume safe --from-beginning --exit-when-idle 500 > "$work/rescued" 2> /dev/null
check "all 1,000 confirmed messages are there" "$(md5sum < "$work/sent")" "$(sort "$work/rescued" | md5sum)"

echo
if [ "$failures" -gt 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "All checks passed."

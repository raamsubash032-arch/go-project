#!/usr/bin/env bash
# Kill the Raft leader of a 3-broker cluster while a producer is writing, then
# check that every acknowledged message is stored exactly once, on every broker.
#
#   scripts/demo-cluster.sh           # brokers in Docker (docker compose)
#   MODE=local scripts/demo-cluster.sh   # brokers as local processes
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${MODE:-docker}
N=${N:-2000}                      # messages to produce
TOPIC=demo-$(date +%s)
ADDRS=localhost:9101,localhost:9102,localhost:9103
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

go build -o bin/mq ./cmd/mq       # the client runs on the host
MQ=./bin/mq

# --- how to start, kill and read logs of a broker, per mode ---
if [ "$MODE" = docker ]; then
  up()     { docker compose up -d --build --wait n1 n2 n3 >/dev/null 2>&1 || docker compose up -d --build; }
  start()  { docker compose start "$1" >/dev/null; }
  kill9()  { docker compose kill -s KILL "$1" >/dev/null; }
  logs()   { docker compose logs --no-log-prefix "$1" 2>/dev/null; }
  down()   { :; }  # leave the cluster running; `docker compose down -v` to remove it
else
  PEERS=n1=localhost:9101,n2=localhost:9102,n3=localhost:9103
  start() {
    local i=${1#n}
    "$MQ" serve --id "$1" --addr ":910$i" --dir "$WORK/$1" --peers "$PEERS" >>"$WORK/$1.log" 2>&1 &
    echo $! >"$WORK/$1.pid"
  }
  up()     { for n in n1 n2 n3; do start $n; done; }
  kill9()  { kill -9 "$(cat "$WORK/$1.pid")"; wait "$(cat "$WORK/$1.pid")" 2>/dev/null || true; }
  logs()   { cat "$WORK/$1.log"; }
  down()   { for n in n1 n2 n3; do kill "$(cat "$WORK/$n.pid")" 2>/dev/null || true; done; wait 2>/dev/null || true; }
fi

leader() {  # the most recent leader any broker has logged, by term
  for n in n1 n2 n3; do logs $n; done | grep "raft: new leader" |
    sed -E 's/.*leader=(n[0-9]).*term=([0-9]+).*/\2 \1/' | sort -n | tail -1 | cut -d' ' -f2
}

stored() {  # total records of $TOPIC on broker $1
  "$MQ" topics list --addr "$1" | awk -v t="$TOPIC" '$1 == t { s += $4 - $3 } END { print s + 0 }'
}

echo "== starting 3 brokers ($MODE)"
up
for _ in $(seq 50); do [ -n "$(leader)" ] && break; sleep 0.2; done
L=$(leader); echo "   leader: $L"

echo "== producing $N messages to $TOPIC"
seq 1 "$N" | "$MQ" produce --addr "$ADDRS" --topic "$TOPIC" >"$WORK/acks" &
PRODUCER=$!
sleep 3
echo "== kill -9 the leader ($L) after $(wc -l <"$WORK/acks" | tr -d ' ') acknowledged writes"
kill9 "$L"
sleep 2
echo "   new leader: $(leader); producer still going: $(wc -l <"$WORK/acks" | tr -d ' ') acknowledged"
echo "== restarting $L"
start "$L"
wait $PRODUCER
ACKED=$(wc -l <"$WORK/acks" | tr -d ' ')
echo "   producer done: $ACKED acknowledged"

echo "== checking every broker"
ok=1
for i in 1 2 3; do
  for _ in $(seq 50); do [ "$(stored localhost:910$i)" = "$ACKED" ] && break; sleep 0.2; done
  got=$(stored localhost:910$i)
  echo "   n$i: $got records"
  [ "$got" = "$ACKED" ] || ok=0
done
down
if [ $ok = 1 ] && [ "$ACKED" = "$N" ]; then
  echo "PASS: $N acknowledged, $N stored on every broker: nothing lost, nothing duplicated"
else
  echo "FAIL: produced $N, acknowledged $ACKED; see counts above"; exit 1
fi

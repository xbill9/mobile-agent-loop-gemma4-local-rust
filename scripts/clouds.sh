#!/bin/bash
# Three signed hosts on this machine standing in for three clouds (their cloud
# is declared, not detected), and what must hold before they are real ones:
# strangers are refused, a job survives being moved, a killed host and a lost
# reply, and no agent is ever in two places. Starts and stops its own hosts on
# :8101-:8103 (:8112 is a proxy in front of the second); needs no other hosts.
set -u
cd "$(dirname "$0")/.."
BIN=$PWD/target/release
D=$(mktemp -d)
G=http://localhost:8101 W=http://localhost:8112 Z=http://localhost:8103
export AGLET_HOME=$G AGLET_KEY=$D/op.key AGLET_PEERS=$D/peers.json
PASS=0 FAIL=0
declare -A PID
for p in 8101 8102 8103 8112; do
  if (exec 3<>/dev/tcp/127.0.0.1/$p) 2>/dev/null; then echo "port $p is in use"; exit 1; fi
done
trap 'kill ${PID[*]} 2>/dev/null; wait 2>/dev/null; if [ $FAIL = 0 ]; then rm -rf "$D"; else echo "logs in $D"; fi' EXIT

A() { "$BIN/aglet" "$@"; }
check() {  # name command...
  local name=$1; shift
  if "$@"; then echo "ok    $name"; PASS=$((PASS+1)); else echo "FAIL  $name"; FAIL=$((FAIL+1)); fi
}
field() { A where "$1" | jq -r "$2"; }
wait_for() {  # id jq-filter expected [secs]
  for _ in $(seq $((${4:-15}*5))); do [ "$(field "$1" "$2" 2>/dev/null)" = "$3" ] && return 0; sleep 0.2; done
  echo "      got: $(field "$1" "$2")"; return 1
}
refused() {  # expected-words command...
  local want=$1 out; shift
  if out=$("$@" 2>&1); then echo "      was accepted"; return 1; fi
  case $out in *"$want"*) return 0;; *) echo "      got: $out"; return 1;; esac
}
copies() {  # how many hosts have this agent
  local n=0
  for h in $G $W $Z; do
    n=$((n + $(A list --home $h | jq --arg i "$1" '[.residents[] | select(.id==$i)] | length')))
  done
  echo $n
}
start() {  # name port advertise cloud
  "$BIN/host" --name "$1" --port "$2" --advertise "$3" --cloud "$4" --store "$D/$1" \
    --services specs,compute --allow uptime --key "$D/$1.key" --peers "$D/peers.json" >> "$D/$1.log" 2>&1 &
  PID[$1]=$!
  for _ in $(seq 50); do curl -sf "http://localhost:$2/.well-known/agent-card.json" > /dev/null && return; sleep 0.1; done
  echo "$1 did not start"; tail -3 "$D/$1.log"; FAIL=1; exit 1
}
gcp() { start gcp 8101 $G gcp:us-central1:local; }
aws() { start aws 8102 $W aws:us-east-1:local; }
azure() { start azure 8103 $Z azure:westus2:local; }

env -u AGLET_KEY -u AGLET_PEERS bash -c '
  "$0" keygen gcp "$1/gcp.key" --url '$G'; "$0" keygen aws "$1/aws.key" --url '$W'
  "$0" keygen azure "$1/azure.key" --url '$Z'; "$0" keygen operator "$1/op.key"' "$BIN/aglet" "$D" | jq -s . > "$D/peers.json"
env -u AGLET_KEY -u AGLET_PEERS "$BIN/aglet" keygen stranger "$D/stranger.key" > /dev/null
python3 scripts/lossy_proxy.py 8112 8102 "$D/lose" & PID[proxy]=$!
gcp; aws; azure
N=20000000 PRIMES=1270607  # pi(2*10^7)
job() { A count $N "$@" | jq -r .id; }
right() {  # id: the total is right and every number was counted once
  wait_for "$1" .last_event finished 60 &&
    test "$(field "$1" '.result.result | "\(.primes|floor) \(.shares_add_up)"')" = "$PRIMES true"
}
route() { test "$(field "$1" '[.result.result.shares[].host] | join(",")')" = "$2"; }

echo "1. who may talk to a host"
check "a key file is private" test "$(stat -c %a "$D/gcp.key")" = 600
check "an unsigned request is refused" refused "not a signed message" env -u AGLET_KEY -u AGLET_PEERS "$BIN/aglet" list
check "a stranger's key is refused" refused "unknown key" env AGLET_KEY="$D/stranger.key" "$BIN/aglet" list
check "an open port without keys is refused" refused "give --key and --peers" \
  timeout 5 "$BIN/host" --name x --port 8199 --bind 0.0.0.0 --store "$D/x"
check "the plain listing is off" test "$(curl -s -o /dev/null -w '%{http_code}' $G/aglets)" = 404

echo "2. survey"
A cloud
check "one trip saw the two other clouds" \
  test "$(A cloud --json | jq -r '[.result.result.outcomes[].value.cloud.provider] | join(",")')" = aws,azure

echo "3. evacuate: drain gcp's neighbour while it works"
id=$(job --at $W)
check "working at aws" wait_for "$id" .host aws
sleep 1
held=$(A monitor file.exist /x --at $W --poll 60 | jq -r .id)
check "a second agent there, deactivated" wait_for "$held" .host aws
A deactivate "$held" > /dev/null; wait_for "$held" .last_event deactivated
A drain $W --to $Z
check "the job goes on at azure" wait_for "$id" .host azure
check "the deactivated one is held at azure" wait_for "$held" '.host + " " + .last_event' "azure deactivated"
check "its post moved too" test "$(A snapshot "$held" | jq -r .agent.post)" = $Z
check "a drained host takes no agents" refused "draining" A exec uptime $W
check "right total" right "$id"
check "done partly at aws, partly at azure" route "$id" aws,azure
A undrain $W > /dev/null
check "open again" A exec uptime $W

echo "4. kill a host in the middle of the job"
id=$(job --at $Z)
check "working at azure" wait_for "$id" .host azure; sleep 1
kill -9 "${PID[azure]}"; wait "${PID[azure]}" 2>/dev/null
before=$(jq -r .json "$D/azure/running/$id.json" | jq .agent.next)
check "its last step is on disk" test "$before" -gt 0
azure
check "it resumes by itself" wait_for "$id" .last_event resumed 5
check "right total" right "$id"

echo "5. lose the reply to a move"
id=$(job --at $Z)
check "working at azure" wait_for "$id" .host azure
touch "$D/lose"
A drain $Z --to $W
check "the reply was lost" test ! -e "$D/lose"
check "the move was in doubt" grep -q '"in_doubt"' "$D/azure.log"
check "and sent again" grep -q "$id" "$D/aws/receipts"
check "one copy" test "$(copies "$id")" = 1
check "right total" right "$id"
A undrain $Z > /dev/null

echo "6. kill the sender while a move is in doubt"
id=$(job --at $Z)
check "working at azure" wait_for "$id" .host azure
touch "$D/lose"
A drain $Z --to $W > /dev/null 2>&1 & d=$!
for _ in $(seq 100); do [ -e "$D/lose" ] || break; sleep 0.02; done
kill -9 "${PID[azure]}"; wait "${PID[azure]}" 2>/dev/null; kill $d 2>/dev/null
azure; sleep 1
check "one copy after the sender restarts" test "$(copies "$id")" = 1
check "right total" right "$id"
check "finished once" test "$(grep -h '"finished"' "$D"/*.log | grep -c "${id:0:8}")" = 1

echo "7. restart home: it still knows its agents"
kill "${PID[gcp]}"; wait "${PID[gcp]}" 2>/dev/null; gcp
check "the result is still there" test "$(field "$id" '.result.result.primes|floor')" = $PRIMES

echo "$PASS passed, $FAIL failed"
[ "$FAIL" = 0 ]

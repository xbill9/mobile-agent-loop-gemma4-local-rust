#!/bin/bash
# Exercise every mobility operation against the running hosts with tourist
# agents (no model calls), and check each outcome from the home registry.
#   NOLLM=1 ./run_local.sh &   then   scripts/mobility.sh
# Test 5 restarts the review host, with the arguments run_local.sh uses.
set -u
cd "$(dirname "$0")/.."
A=target/release/aglet
L=http://localhost:8001 R=http://localhost:8002 P=http://localhost:8003
PASS=0 FAIL=0
check() {  # name command...
  local name=$1; shift
  if "$@"; then echo "ok    $name"; PASS=$((PASS+1)); else echo "FAIL  $name"; FAIL=$((FAIL+1)); fi
}
launch() { "$A" "$@" | jq -r .id; }
field() { "$A" where "$1" | jq -r "$2"; }
wait_for() {  # id jq-filter expected [secs]
  for _ in $(seq $((${4:-30}*5))); do [ "$(field "$1" "$2")" = "$3" ] && return 0; sleep 0.2; done
  return 1
}
at() { wait_for "$1" '.host + " " + .last_event' "$2 arrived" "${3:-10}"; }
send() {  # retry: a message can miss an agent that is between hosts
  for _ in $(seq 10); do "$A" message "$1" "$2" > /dev/null 2>&1 && return 0; sleep 0.3; done
  return 1
}

echo "1. dispatch: a tour of three hosts and back home"
id=$(launch tour $L $R $P)
check "finished" wait_for "$id" .last_event finished 30
check "visited library, review, press in order" \
  test "$(field "$id" '[.result.result.visits[].host] | join(",")')" = library,review,press
check "four handoffs, all accepted" test "$(field "$id" '.handoffs | length')" = 4
check "hop records travelled with it" test "$(field "$id" '.result.hops | length')" = 4

echo "2. retract: pull a lingering agent home, then activate it"
id=$(launch tour $L $R --linger 30)
check "lingering at the library" at "$id" library
"$A" retract "$id" > /dev/null
check "retracted home and held there" wait_for "$id" '.host + " " + .last_event' "home deactivated" 10
"$A" activate "$id" > /dev/null
check "resumed: on to the review host" at "$id" review 15
send "$id" stop
check "finished" wait_for "$id" .last_event finished 15
check "visited library then review" \
  test "$(field "$id" '[.result.result.visits[].host] | join(",")')" = library,review

echo "3. clone: copy an agent while it lingers; both finish"
id=$(launch tour $L $R --linger 4)
check "lingering at the library" at "$id" library
"$A" clone "$id" > /dev/null
child=""
for _ in $(seq 25); do
  child=$("$A" list | jq -r --arg p "$id" '.registry[] | select(.parent==$p) | .id')
  [ -n "$child" ] && break; sleep 0.2
done
check "clone registered with its parent" test -n "$child"
check "parent finished" wait_for "$id" .last_event finished 30
check "clone finished" wait_for "$child" .last_event finished 30
check "clone visited the same hosts" \
  test "$(field "$child" '[.result.result.visits[].host] | join(",")')" = library,review

echo "4. message: a postcard delivered at the next step boundary"
id=$(launch tour $L --linger 3)
check "lingering at the library" at "$id" library
send "$id" "greetings from home"
check "finished" wait_for "$id" .last_event finished 30
check "postcard was read" test "$(field "$id" '.result.result.postcards | join(",")')" = "greetings from home"

echo "5. deactivate to disk, restart the host, activate"
id=$(launch tour $R $P --linger 30)
check "lingering at review" at "$id" review
"$A" deactivate "$id" > /dev/null
check "deactivated at review" wait_for "$id" '.host + " " + .last_event' "review deactivated" 10
check "stored on review's disk" test -f "store/review/$id.json"
fuser -k 8002/tcp > /dev/null 2>&1; sleep 1
target/release/host --name review --port 8002 --services judge,specs --allow uptime \
  --allow "uname -a" --allow "df -h" --allow "free -m" >> logs/review.log 2>&1 &
for _ in $(seq 40); do curl -sf $R/.well-known/agent-card.json > /dev/null && break; sleep 0.25; done
check "restarted host lists it as deactivated" \
  test "$(curl -s $R/aglets | jq -r --arg i "$id" '.residents[] | select(.id==$i) | .status')" = deactivated
"$A" activate "$id" > /dev/null
send "$id" stop
check "finished" wait_for "$id" .last_event finished 40
check "resumed from review: one departure from review after the restart" \
  test "$(field "$id" '[.handoffs[] | select(.from == "review")] | length')" = 1
check "kept its review visit across the restart" \
  test "$(field "$id" '.result.result.visits[0].host')" = review

echo "$PASS passed, $FAIL failed"
[ "$FAIL" = 0 ]

#!/bin/bash
# Exercise monitor agents against the running hosts (make run-nollm), after the
# scenarios of McLean 1999, section 5.6: a process range, a log string, a live
# update, and SNMP. The SNMP checks run only if SNMP_TARGET (HOST:PORT) is set,
# to the value the hosts were started with.
set -u
cd "$(dirname "$0")/.."
A=target/release/aglet
LOG=$PWD/logs/demo.log
check() {  # name command...
  local name=$1; shift
  if "$@"; then echo "ok    $name"; else echo "FAIL  $name"; fi
}
launch() { "$A" monitor "$@" | jq -r .id; }
field() { "$A" where "$1" | jq -r "$2"; }
wait_for() {  # id jq-filter expected
  for _ in $(seq 60); do [ "$(field "$1" "$2")" = "$3" ] && return 0; sleep 0.2; done
  echo "      got: $(field "$1" "$2")"; return 1
}
kinds() { wait_for "$1" '[.alerts[].kind] | join(",")' "$2"; }
snap() { "$A" snapshot "$1" | jq -r ".agent$2"; }
polled() {  # id checks: wait until it has checked at least this often
  for _ in $(seq 60); do [ "$(snap "$1" .checks 2>/dev/null || true)" -ge "$2" ] 2>/dev/null && return 0; sleep 0.2; done; return 1
}
refused() { ! "$A" "$@" > /dev/null 2>&1; }
finish() { "$A" message "$1" stop > /dev/null; wait_for "$1" .last_event finished; }
DEMO=logs/demo-httpd  # a process name nothing else has
cp "$(command -v sleep)" "$DEMO"
OUT=$(mktemp -d)
trap 'rm -rf "$DEMO" "$OUT"' EXIT

processes() {
trap 'kill $(jobs -p) 2>/dev/null' EXIT
echo "1. process.maxmin: between 1 and 2 processes"
"$DEMO" 120 & p1=$!
id=$(launch process.maxmin demo-httpd 1 2 --poll 1 --exec uptime)
check "in range: checks, no alert" polled "$id" 2
check "no alert yet" kinds "$id" ""
kill $p1; wait $p1 2>/dev/null
check "process gone: one alert" kinds "$id" satisfied
check "its action ran uptime" test "$(field "$id" '.alerts[0].action.exit')" = 0
n=$(snap "$id" .checks)
check "polls on" polled "$id" $((n+2))
check "and does not repeat the alert" kinds "$id" satisfied
"$DEMO" 120 &
check "process back: cleared" kinds "$id" satisfied,cleared
check "stop sends it home" finish "$id"
check "it carried its alerts home" test "$(field "$id" '.result.result.alerts | length')" = 2
}

files() {  # 2 to 4 share one log
echo "2. file.string: [error], then updated live to [warning]"
echo "[notice] started" > "$LOG"
id=$(launch file.string "$LOG" "[error]" --poll 1)
check "nothing to report" polled "$id" 2
echo "[error] one" >> "$LOG"
check "error line reported" kinds "$id" satisfied
echo "[error] two" >> "$LOG"
check "a new error line is a new alert" kinds "$id" satisfied,satisfied
"$A" update "$id" --parm1 "[warning]" --poll 600 > /dev/null
for _ in $(seq 60); do [ "$(snap "$id" .version)" = 2 ] && break; sleep 0.2; done
check "updated without a restart" test "$(snap "$id" .version)" = 2
check "both fields changed" test "$(snap "$id" '.spec | .parm1 + .poll')" = "[warning]600"
check "it kept its history" test "$(snap "$id" '.alerts | length')" = 2
check "a bad update is refused" refused update "$id" --poll 0
echo "[warning] low disk" >> "$LOG"
"$A" update "$id" --poll 1 > /dev/null
check "an update ends the 600 s wait; warning reported" \
  wait_for "$id" '.alerts[-1].message | endswith("[warning] low disk")' true
check "stop sends it home" finish "$id"

echo "3. file.rate and the edges of what a host opens"
printf %0100d 0 > "$LOG"
id=$(launch file.rate "$LOG" 50 --poll 1)
check "steady size: checks" polled "$id" 2
printf %0100d 0 >> "$LOG"
check "doubled: one alert" kinds "$id" satisfied
check "stop sends it home" finish "$id"
id=$(launch file.exist /etc/passwd --poll 1 --checks 2)
check "a file the host has not opened is an error" kinds "$id" error
check "--checks 2 brings it home by itself" wait_for "$id" .last_event finished
check "a check that makes no sense is refused" refused monitor file.maxmin "$LOG" 5 1

echo "4. an agent retracted, then activated, resumes its post"
id=$(launch file.exist "$LOG" --poll 1)
check "alerted" kinds "$id" satisfied
"$A" retract "$id" > /dev/null
check "held at home" wait_for "$id" '.host + " " + .last_event' "home deactivated"
"$A" activate "$id" > /dev/null
check "back at the library" wait_for "$id" .host library
n=$(snap "$id" .checks)
check "checking again" polled "$id" $((n+1))
check "without repeating its alert" kinds "$id" satisfied
check "stop sends it home" finish "$id"
}

snmp() {
if [ -n "${SNMP_TARGET:-}" ]; then
  echo "5. snmp: $SNMP_TARGET"
  M=$SNMP_TARGET/1.3.6.1.2.1
  id=$(launch snmp.exist $M.1.1.0 --poll 1 --checks 1)
  check "sysDescr exists" kinds "$id" satisfied
  check "with its value" test "$(field "$id" '.alerts[0].message | contains("exists: Linux")')" = true
  id=$(launch snmp.absent $M.1.99.0 --poll 1 --checks 1)
  check "a missing object is absent" kinds "$id" satisfied
  id=$(launch snmp.maxmin $M.25.1.6.0 0 1 --poll 1 --checks 1)
  check "hrSystemProcesses is above 1" kinds "$id" satisfied
  id=$(launch snmp.maxmin $M.25.1.6.0 1 1000000 --poll 1 --checks 1)
  check "and within 1 to 1000000: comes home silent" wait_for "$id" '.last_event + (.alerts | length | tostring)' finished0
  id=$(launch snmp.exist localhost:9/1.3.6.1.2.1.1.1.0 --poll 1 --checks 1)
  check "an SNMP agent the host has not opened is an error" kinds "$id" error
fi
}

# The three groups touch different things, so they run side by side.
processes > "$OUT/1" 2>&1 &
files > "$OUT/2" 2>&1 &
snmp > "$OUT/3" 2>&1 &
wait
cat "$OUT"/[123]
FAIL=$(cat "$OUT"/[123] | grep -c "^FAIL ")
echo "$(cat "$OUT"/[123] | grep -c "^ok ") passed, $FAIL failed"
[ "$FAIL" = 0 ]

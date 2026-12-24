#!/bin/bash
# Start four mobile-agent hosts. Course agents travel between them; every model
# call goes to Gemma 4 on llama-server at $GEMMA_API (start it first: make serve).
#   home    :8000  web app, launches agents and tracks where they are
#   library :8001  wikipedia, weather, specs, exec
#   review  :8002  judge, specs, exec
#   press   :8003  publish, specs, exec
# NOLLM=1 skips the llama-server check (the tourist agents in scripts/mobility.sh use no model).
cd "$(dirname "$0")"
LOGS=$PWD/logs; mkdir -p "$LOGS"
BIN=$PWD/target/release
fuser -k 8000/tcp 8001/tcp 8002/tcp 8003/tcp 2>/dev/null

export GEMMA_MODEL=${GEMMA_MODEL:-gemma-4-e2b}
export GEMMA_API=${GEMMA_API:-http://127.0.0.1:8080/v1}
if [ -z "$NOLLM" ]; then
  curl -sf "${GEMMA_API%/v1}/health" >/dev/null || { echo "llama-server not answering at $GEMMA_API; run make serve"; exit 1; }
fi

PIDS=()
start() {  # name port [host args...]
  local name=$1 port=$2; shift 2
  "$BIN/host" --name "$name" --port "$port" "$@" >> "$LOGS/$name.log" 2>&1 &
  PIDS+=($!)
}
start home 8000 --web
# Command lines visiting agents may run (aglet exec); hosts bind to 127.0.0.1.
ALLOW=(--allow uptime --allow "uname -a" --allow "df -h" --allow "free -m")
# What monitors may look at from the library: one demo log, and one SNMP agent.
start library 8001 --services wikipedia,weather,specs "${ALLOW[@]}" \
  --allow-file "$LOGS/demo.log" --allow-snmp "${SNMP_TARGET:-localhost:161}"
start review 8002 --services judge,specs "${ALLOW[@]}"
start press 8003 --services publish,specs "${ALLOW[@]}"
for p in 8000 8001 8002 8003; do
  for i in $(seq 60); do curl -sf "http://localhost:$p/.well-known/agent-card.json" >/dev/null && break; sleep 0.5; done
done

echo "home :8000 (web app)  library :8001  review :8002  press :8003"
echo "Web app: http://localhost:8000   (model $GEMMA_MODEL at $GEMMA_API, logs in logs/)"
trap 'kill ${PIDS[*]} 2>/dev/null; exit' INT TERM
wait

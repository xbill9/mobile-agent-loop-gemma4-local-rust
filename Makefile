# Mobile agents in the manner of Java Aglets, in Rust over A2A: a course agent travels
# between hosts (library, review, press) carrying its own state, and every model call
# goes to Gemma 4 on the local GPU through llama.cpp.

M ?= e2b
TOPICS = "the history of the Erie Canal" "how vaccines train the immune system" \
  "the basics of photosynthesis" "the French Revolution" "how TCP congestion control works" \
  "the life cycle of stars"

.PHONY: help build serve stop run run-nollm mobility monitor clouds samples smoke lint test check

help:
	@echo "make build          cargo build --release (host, aglet CLI, smoke)"
	@echo "make serve [M=e4b]  serve Gemma 4 on :8080 in the background"
	@echo "make stop           stop llama-server and the four hosts"
	@echo "make run            build, then start the hosts: home :8000 (web), library :8001, review :8002, press :8003"
	@echo "make run-nollm      the same without a model, for make mobility"
	@echo "make mobility       with the hosts going: dispatch, retract, clone, message, deactivate/restart/activate"
	@echo "make monitor        with the hosts going: monitor agents, live update; SNMP too if SNMP_TARGET=HOST:PORT"
	@echo "make clouds         three signed hosts as stand-in clouds: evacuation, a killed host, a lost reply"
	@echo "make samples        with the hosts going: hello, weather, specs and exec agents"
	@echo "make smoke          with make run going: six course agents, scored by code"
	@echo "make lint | test | check"

build:
	cargo build --release

serve:
	mkdir -p logs
	$$(command -v setsid) nohup ./serve.sh $(M) > logs/server-$(M).log 2>&1 < /dev/null &
	@for i in $$(seq 120); do curl -sf localhost:8080/health >/dev/null && echo "gemma-4-$(M) up on :8080" && exit 0; sleep 1; done; echo "server not up, see logs/server-$(M).log"; exit 1

stop:
	-fuser -k 8000/tcp 8001/tcp 8002/tcp 8003/tcp
	-pkill -x llama-server

run: build
	GEMMA_MODEL=gemma-4-$(M) ./run_local.sh

run-nollm: build
	NOLLM=1 ./run_local.sh

mobility:
	scripts/mobility.sh

CITY ?= London
samples:
	target/release/aglet hello
	target/release/aglet weather "$(CITY)"
	target/release/aglet specs
	target/release/aglet exec uptime

clouds: build
	scripts/clouds.sh

monitor:
	scripts/monitor.sh

smoke:
	target/release/smoke $(TOPICS)

lint:
	cargo fmt --check
	cargo clippy --release --all-targets -- -D warnings
	bash -n serve.sh run_local.sh scripts/mobility.sh scripts/monitor.sh scripts/clouds.sh

test:
	cargo test --release

check: lint test

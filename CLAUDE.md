# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Mobile agents in the manner of IBM's Java Aglets, in Rust over A2A, on local Gemma 4. Sibling of `~/multi-agent-loop-gemma4-local-rust`: the same course-building work (research, judge, write) and the same frontend, but done by one agent that travels between hosts instead of an orchestrator calling three agents.

## Commands

`make check` (fmt, clippy `-D warnings`, unit tests), `make serve`, `make run` (four hosts), `make run-nollm` + `make mobility` (24 checks of dispatch, retract, clone, message, deactivate/restart/activate with model-free tourist agents, about 8 s), `make monitor` (monitor agents, about 10 s; its SNMP checks run only if `SNMP_TARGET=HOST:PORT` was set for both the hosts and the script), `make clouds` (starts three signed hosts of its own on :8101-:8103, 30 checks, about 13 s), `make samples` (the four model-free errands: hello, weather, specs, exec; weather needs the network), `make smoke` (six course agents through :8000, scored by code), `make stop`.

- One test: `cargo test --release <name>` (e.g. `cargo test --release aglet::tests`). Tests live in `aglet`, `envelope`, `cloud`, `exec`, `identity`, `monitor`, `store`, `worker`, `observe`, `pipeline`, `gemma`, `specs`, `wiki`; `host.rs` and the binaries have none, so host behaviour is covered only by `make mobility`, `make clouds`, `make monitor` and `make smoke`.
- `make serve M=e4b` picks the model; `./serve.sh e2b|e4b [1650ti|irisxe]` picks hardware (default 1650ti if `nvidia-smi` exists, else irisxe, which is E2B only). The 1650ti paths come from `~/gemma4-dev/local-llamacpp-1650ti-*/tpu.env`.
- `make smoke` takes `APP_URL`, `SMOKE_REPS`, `SMOKE_OUT` (JSONL; past runs are in `results/`).
- Logs: `logs/<host>.log`, `logs/server-<M>.log`. `RUST_LOG` filters (default `info`).

## Layout

- `src/envelope.rs`: what travels. JSON via serde, SHA-256 digest, wire version, size and hop limits. Code does not travel (weak mobility): the `Aglet` enum's `kind` tag picks behaviour on arrival, so every host must be built with the same agent types.
- `src/aglet.rs`: agents are state machines. `step` does one unit of work with the host's `Services` and returns an `Action` (`Continue`, `Wait`, `Alert`, `Dispatch`, `Finish`). Serialisation happens only between steps. `CourseAglet` goes where the service it needs is; `Tourist` is model-free, for the mobility tests. Unit tests run whole journeys over fake hosts, serialising at every hop.
- `src/errand.rs`: `Errand`, the sample agent: visit stops, do one `Task` (hello, weather, specs, exec) at each, go home. A failure at a stop is an outcome, not an error. To add a task: a `Task` variant, an arm in `perform`, a `Services` method if it needs one, a CLI command. `src/weather.rs`, `src/specs.rs` (`/proc` under SNMP names) and `src/exec.rs` implement the services.
- `src/monitor.rs`: `Monitor`, the resident agent: a `Spec` (`subject.pattern` command, attrib, parms, action, poll) that `Control::Update` changes while it runs. `src/observe.rs`: what a host shows it (files, `/proc` process counts, SNMPv2c GET).
- `src/store.rs`: agents on disk (held, running, moving) and arrival receipts. `src/identity.rs`: signed requests and replies, keys, peers. `src/cloud.rs`: instance metadata. `src/worker.rs`: the prime-counting job, evacuation's test load, with `--roam`.
- `src/host.rs`: the `AgletContext`. One A2A agent per host; operations are data parts `{"op": ...}`. The home host keeps the registry and forwards requests for agents elsewhere.
- `CourseAglet` phases: Research (library) → Judge (review) → Build/publish (press) → home, looping back to Research on a failed verdict up to `MAX_ROUNDS` (default 3). It finds hosts through its `Itinerary`, the library/review/press URLs the launching host had (`LIBRARY_URL`, `REVIEW_URL`, `PRESS_URL`), so there is no service discovery.
- `src/gemma.rs`: llama-server chat client (`GEMMA_API`, `GEMMA_MODEL`, `GEMMA_RETRY_EMPTY`). `src/wiki.rs`: the `search_wikipedia` tool. `src/pipeline.rs`: pure logic shared with the sibling: judge verdict schema/parsing and the course scoring `smoke` uses. `src/a2a_util.rs`: serving a handler as an A2A agent and calling one (`Remote`, `Reply`).
- HTTP beyond A2A: every host serves `GET /aglets` and `GET /aglets/{id}`; `--web` (home) also serves `frontend/` and `POST /api/chat_stream`, which launches a course agent and streams its journey as NDJSON.
- Binaries: `host`, `aglet` (CLI, accepts id prefixes), `smoke`. Ports: home 8000 (web), library 8001 (wikipedia, weather), review 8002 (judge), press 8003 (publish), those three also specs and exec, llama-server 8080.

## Gotchas

- Reports from different hosts race. A sender reports `dispatched` only after the destination accepted, often after the destination reported `arrived`, or even `finished`. The registry therefore takes location only from non-`dispatched` events, and only if their hop count is not behind what it has seen. Keep that rule when adding events.
- A retract that the home host forwards must go back to the agent's home (the default comes from the envelope's `home`), never to the host that is serving the request.
- `Wait` ends early on a control request or a message.
- The travelling envelope rides in the A2A data part as a JSON string: the data part is a protobuf `Struct`, which would turn its integers into floats. Numbers read from op data parts use `as_f64`.
- `store/<host>/` holds deactivated agents (they survive a restart) and published courses; it is gitignored.
- `pipeline::forced_fail` documents `JUDGE_FAIL_FIRST=1`, but nothing reads that variable or calls the function in this repo.
- A move: `dispatch` records it, `deliver` sends the same bytes until the outcome is known. Only a `Refused` error (the host's own answer, signed when there are keys) or never having connected means "not taken"; any other error is in doubt and must be retried, never treated as a failure. The destination writes agent, then receipt, then answers. Keep those orders.
- After any restart, a held and a running record of one agent are resolved in `Store::open`: the running one wins only if it is `moving`.
- An agent's `step` must ask to leave again if its `Dispatch` was not carried out (an order can come first), and may be repeated after a crash.
- `Aglet::undeliverable` decides whether an agent goes on where it is when a host cannot be reached; `relocate` moves an agent that belongs to a host being drained.
- `observe` shows only files and SNMP agents opened with `--allow-file`/`--allow-snmp`, for the same reason as `exec` below; the SNMP community must not go into an envelope.
- A `progress` event follows any event that changes an agent's status line, so tests should check the agent's own fields or `alerts`, not `last_event`.
- `exec` runs only command lines that match a host's `--allow` exactly, never through a shell: hosts without `--peers` do not authenticate callers, so do not loosen it to program names or prefixes.
- Envelope limits: `MAX_BYTES` 1 MiB, `MAX_HOPS` 64, `WIRE_VERSION` 1 (`src/envelope.rs`). A course envelope is about 13 KB by the last hop.
- `scripts/mobility.sh` restarts the review host in test 5 with its own copy of the `run_local.sh` arguments, so change both; run it against `make run-nollm` hosts.

## Rust

Edition 2024. Keep dependency versions at the latest release; never pin one lower than `Cargo.lock` has.

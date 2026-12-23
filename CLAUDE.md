# CLAUDE.md

Mobile agents in the manner of IBM's Java Aglets, in Rust over A2A, on local Gemma 4. Sibling of `~/multi-agent-loop-gemma4-local-rust`: the same course-building work (research, judge, write) and the same frontend, but done by one agent that travels between hosts instead of an orchestrator calling three agents.

## Commands

`make check` (fmt, clippy `-D warnings`, unit tests), `make serve`, `make run` (four hosts), `make run-nollm` + `make mobility` (24 checks of dispatch, retract, clone, message, deactivate/restart/activate with model-free tourist agents, about 8 s), `make smoke` (six course agents through :8000, scored by code), `make stop`.

## Layout

- `src/envelope.rs`: what travels. JSON via serde, SHA-256 digest, wire version, size and hop limits. Code does not travel (weak mobility): the `Aglet` enum's `kind` tag picks behaviour on arrival, so every host must be built with the same agent types.
- `src/aglet.rs`: agents are state machines. `step` does one unit of work with the host's `Services` and returns an `Action` (`Continue`, `Wait`, `Dispatch`, `Finish`). Serialisation happens only between steps. `CourseAglet` goes where the service it needs is; `Tourist` is model-free, for the mobility tests. Unit tests run whole journeys over fake hosts, serialising at every hop.
- `src/host.rs`: the `AgletContext`. One A2A agent per host; operations are data parts `{"op": ...}`. The home host keeps the registry and forwards requests for agents elsewhere.
- Binaries: `host`, `aglet` (CLI, accepts id prefixes), `smoke`. Ports: home 8000 (web), library 8001 (wikipedia), review 8002 (judge), press 8003 (publish), llama-server 8080.

## Gotchas

- Reports from different hosts race. A sender reports `dispatched` only after the destination accepted, often after the destination reported `arrived`, or even `finished`. The registry therefore takes location only from non-`dispatched` events, and only if their hop count is not behind what it has seen. Keep that rule when adding events.
- A retract that the home host forwards must go back to the agent's home (the default comes from the envelope's `home`), never to the host that is serving the request.
- `Wait` ends early on a control request or a message.
- The travelling envelope rides in the A2A data part as a JSON string: the data part is a protobuf `Struct`, which would turn its integers into floats. Numbers read from op data parts use `as_f64`.
- `store/<host>/` holds deactivated agents (they survive a restart) and published courses; it is gitignored.
- `scripts/mobility.sh` restarts the review host in test 5; run it against `make run-nollm` hosts.

## Rust

Edition 2024. Keep dependency versions at the latest release; never pin one lower than `Cargo.lock` has.

# Mobile Agents in Rust over A2A, Local Gemma 4 Edition

Mobile agents in the manner of IBM's Java Aglets: one course agent carries its own state from host to host, using the library host to research on Wikipedia, the review host to get its research judged, and the press host to write and publish a course, then goes home. Hosts move agents over A2A v1.0 with the official Rust crates from [a2a-rs](https://github.com/a2aproject/a2a-rs), and every model call goes to Gemma 4 served by llama.cpp on the local machine. No Python, no cloud project and no API key.

Sibling of [multi-agent-loop-gemma4-local-rust](https://github.com/xbill9/multi-agent-loop-gemma4-local-rust), which does the same course-building work with an orchestrator calling three fixed agents. Here one agent travels to the services instead.

Measured on host `pika`: Core i5-1340P, Iris Xe, rustc 1.100.1, a2a-lf 0.4.4, a2a-server-lf 0.6.1, a2a-client-lf 0.3.1, 2026-12-22.

---

#### Findings

**All 24 mobility checks pass** (`make run-nollm`, then `make mobility`, 7.8 seconds): dispatch along a three-host tour and back, retract to home and resume, clone (both copies finish), a message read at the next step boundary, and deactivation to disk that survives a restart of the host, then activation from it. These use model-free tourist agents.

**Course agents complete the full route** (`results/smoke-irisxe.jsonl`, two of the six smoke topics, Gemma 4 E2B on the Iris Xe):

| Topic | Route | Rounds | Verdict | Seconds | Bytes on the last hop | Handoff time, total |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: |
| the history of the Erie Canal | :8001 → :8002 → :8003 → :8000 | 1 | pass | 214.5 | 13,472 | 94.4 ms |
| how vaccines train the immune system | :8001 → :8002 → :8003 → :8000 | 1 | pass | 230.9 | 13,733 | 20.2 ms |

The agent leaves home at about 700 bytes and arrives home with its research, verdict and course at about 13.5 KB. Moving it costs milliseconds; the run time is the model's. The other four topics in `make smoke` are not run yet.

**24 unit tests** cover the envelope, judge verdicts, course scoring, the Gemma client, the Wikipedia tool, the specs parser and summary, the command allow list, and whole agent journeys over fake hosts that serialise the agent at every hop.

---

#### How It Works

| Host | Port | Service it offers visiting agents |
| :--- | ---: | :--- |
| `home` | 8000 | Web app, launches agents, keeps the registry of where each one is |
| `library` | 8001 | `wikipedia`: search, introductions of the top three articles; `weather`: Open-Meteo, no key |
| `review` | 8002 | `judge`: a pass/fail verdict constrained by a JSON schema |
| `press` | 8003 | `publish`: stores the finished course |
| library, review, press | | `specs`: system specs from `/proc`; `exec`: allowed command lines |
| llama-server | 8080 | Gemma 4, OpenAI-compatible API |

- **An agent is a state machine.** Each `step` does one unit of work with the services of the host it is on and returns `Continue`, `Wait`, `Dispatch` or `Finish`. It is serialised only between steps, so a control request reaches it there.
- **State travels; code does not.** The envelope is JSON with a SHA-256 digest, a wire version, and limits of 1 MiB and 64 hops. Its `kind` tag picks the behaviour on arrival, so every host is built with the same agent types.
- **Every host is an A2A agent.** Each operation is one message whose data part names it: `arrive`, `retract`, `clone`, `message`, `deactivate`, `activate`, `launch`, `list`, `where`, `snapshot`, `report`. The home host forwards requests for an agent to wherever the registry last saw it.
- **The course agent loops.** Research, then judge; a failed verdict sends it back to the library, up to `MAX_ROUNDS` (default 3). Sending it the message `stop` makes it build from what it has.

---

#### Sample Agents

Four small agents that use no model. Each visits its stops (library, review and press unless you name others), does one task at each, and carries the outcomes home. With the hosts going (`make run-nollm`), `make samples` runs all four.

```bash
target/release/aglet hello --name World
target/release/aglet weather London
target/release/aglet specs
target/release/aglet exec "df -h" http://localhost:8001 http://localhost:8003
```

- **`hello`** greets from every host. It needs no service, so it is the smallest agent to copy (`src/errand.rs`).
- **`weather`** goes to the library host, which offers Open-Meteo, and brings back the current conditions.
- **`specs`** collects each machine's specs under their SNMP object names and OIDs (`sysDescr`, `sysUpTime`, `sysName`, `ifNumber`, `hrSystemUptime`, `hrSystemProcesses`, `hrMemorySize`), plus free memory, CPUs and load. The agent also computes a summary: the machines seen, the highest load and the least free memory. The values come from Linux `/proc`; no SNMP is spoken.
- **`exec`** is a remote executor. A host runs only the exact command lines it was started with (`host --allow "df -h"`), without a shell, for at most 10 seconds, and returns up to 16 KiB of each output stream.

A refusal at one host is recorded as that stop's outcome and the agent travels on. The command then exits with status 1. `--json` prints the full registry entry.

⚠️ Hosts do not authenticate callers. They bind to 127.0.0.1 by default; before using `--bind` with another address, choose `--allow` and `--services` with that in mind.

---

#### Monitor Agents

A monitor travels to one host, stays there, checks one thing every `--poll` seconds and alerts home. The design follows the extensible management agents of W. C. McLean, *Distributed Application Management with Extensible Agents* (M.Sc. thesis, University of Western Ontario, 1999), whose prototype ran on IBM Aglets.

```bash
target/release/aglet monitor process.maxmin httpd 1 5 --exec uptime
target/release/aglet monitor file.string "$PWD/logs/demo.log" "[error]" --poll 300
target/release/aglet monitor snmp.exist localhost:161/1.3.6.1.2.1.1.1.0
target/release/aglet update ID --parm1 "[warning]" --poll 600   # while it runs
target/release/aglet alerts ID --follow
target/release/aglet message ID stop                            # it comes home with its alerts
```

| Pattern | Satisfied when | `file` (path) | `process` (name) | `snmp` (`HOST:PORT/OID`) |
| --- | --- | --- | --- | --- |
| `exist`, `absent` | it is there, or is not | yes | yes | yes |
| `maxmin MIN MAX` | the number is outside the range | size | count | numeric value |
| `rate PERCENT` | it changed by more than that since the last check | size | count | numeric value |
| `string TEXT` | the text is found | last matching line in the final 1 MiB | no | value |

- It alerts when a check becomes satisfied, clears or cannot run, and stays quiet while nothing changes. A new matching log line is a new alert.
- `--exec` also runs a command line on the host, under the same allow list as `exec`.
- `update` changes only the fields named, takes effect at once, and is refused whole if the result makes no sense.
- A visitor sees only what the host opened: `host --allow-file PATH`, `--allow-snmp HOST:PORT`, and process names where `specs` is offered. The SNMP community (`SNMP_COMMUNITY`, default `public`) stays on the host.
- SNMP is v2c GET only: no traps, SET or v3.

#### Across Clouds

The same host binary is meant to run on one VM in each of GCP, AWS and Azure, with one agent moving between them in the middle of its work. Everything below runs today with three hosts on one machine (`make clouds`); the deployment to real VMs is not in this repo yet.

```bash
aglet hosts                                         # load and memory of every host
aglet cloud                                         # an agent visits each: cloud, region, machine, time per hop
aglet count 20000000 --at $AWS                      # a long job: count primes, a chunk per step
aglet drain $AWS --to $AZURE                        # empty a host; its agents go on at the other
aglet count 1000000000 --at $AWS --roam load        # a job that moves itself to a less busy host
```

- **Signed requests.** With `--key` and `--peers`, every request and reply is signed (Ed25519), names the host it is for, and is accepted once. Unknown keys are refused. A host will not bind beyond this machine without them. `aglet keygen NAME FILE --url URL` makes a key and prints its entry for the peers file, a JSON list. Signing is not encryption: use TLS or a private network between machines. Every peer is fully trusted.
- **A move leaves one agent.** The sender records the move, sends the same bytes until the answer is known, and the destination keeps a receipt on disk, so a repeat is recognised. If the destination never answers again the move stays in doubt; `aglet abandon ID` holds the agent where it was, at the risk of a second copy.
- **A crash loses no agent.** Each is saved before every step and resumes when its host restarts. The step that was cut short is done again, so a step with an outside effect (`exec`) can happen twice.
- **The cloud is read from instance metadata:** provider, region, zone and machine type; never credentials, project or account ids. `--cloud PROVIDER:REGION:MACHINE` declares one instead.
- **The job checks itself.** The prime count is known in advance (1,270,607 below 20 million), and the agent carries which host counted which range, so work lost or repeated in a move would show.

`make clouds` moves the job by draining, kills hosts with `kill -9` in the middle of a job and of a move, and drops the reply to a move with a proxy.

#### Run It

You need llama.cpp, the Gemma 4 E2B exact Q4_0 GGUF ([xbill9/gemma-4-E2B-it-qat-q4_0-exact-gguf](https://huggingface.co/xbill9/gemma-4-E2B-it-qat-q4_0-exact-gguf)), a Rust toolchain with edition 2024, and `jq` for the mobility tests.

`serve.sh e2b|e4b [1650ti|irisxe]` picks the hardware: `1650ti` (CUDA on a 4 GB GTX 1650 Ti) when `nvidia-smi` is present, else `irisxe` (Vulkan on an Intel iGPU, E2B only). Override `LLAMA_SERVER_BIN` and `MODEL_PATH` if your files live elsewhere.

```bash
make serve          # Gemma 4 E2B on :8080
make run            # build, then the four hosts; web app at http://localhost:8000
make smoke          # in a second terminal: six course agents, scored by code
make run-nollm      # the hosts without a model ...
make mobility       # ... and the 24 mobility checks against them
make clouds         # three signed hosts of its own as stand-in clouds
make monitor        # ... and the monitor agents; SNMP too with SNMP_TARGET=HOST:PORT set for both
make samples        # ... and the four sample agents
make check          # fmt, clippy -D warnings, unit tests
make stop
```

The `aglet` CLI talks to the home host (`AGLET_HOME`, default http://localhost:8000) and accepts id prefixes:

```bash
target/release/aglet launch "Create a short course about the Erie Canal."
target/release/aglet tour http://localhost:8001 http://localhost:8002 --linger 10
target/release/aglet list | where ID | snapshot ID | wait ID
target/release/aglet retract ID | clone ID | deactivate ID | activate ID
target/release/aglet message ID "text"
```

Every host also serves `GET /aglets` and `GET /aglets/{id}`. Logs are in `logs/`; deactivated agents and published courses are in `store/<host>/`.

---

#### License

Apache 2.0. The frontend comes from [GoogleCloudPlatform/devrel-demos](https://github.com/GoogleCloudPlatform/devrel-demos) by way of multi-agent-loop.

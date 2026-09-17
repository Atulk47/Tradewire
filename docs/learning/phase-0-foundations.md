# Phase 0 — Foundations

## What was built

The project skeleton and its infrastructure. There is no trading logic yet — this phase
sets up everything the later phases stand on: the repository layout, a reproducible Python
3.12 toolchain (uv + ruff + mypy + pytest), a Makefile of developer commands, a GitHub
Actions CI pipeline, `CLAUDE.md`, and a Docker Compose stack that brings up Kafka (KRaft),
PostgreSQL, Redis, Prometheus and Grafana. The acceptance bar for this phase is simple:
`make up` starts all infrastructure **healthy**, and CI is green on a trivial test.

```mermaid
flowchart LR
  DEV[Developer] -->|make up| DC[Docker Compose]
  DC --> K[(Kafka KRaft)]
  DC --> PG[(PostgreSQL 16)]
  DC --> R[(Redis 7)]
  DC --> PROM[Prometheus]
  DC --> GRAF[Grafana]
  PROM --> GRAF
  DEV -->|make test| CI[ruff + mypy + pytest]
```

## Concepts from first principles

- **Why Docker Compose for infra?** A trading platform is not one program; it is several
  services plus stateful middleware (a log, a database, a cache). Compose lets us declare
  all of that in one file and start it identically on any machine, so "works on my
  machine" stops being a problem. Each service declares a **health check** — a command
  Docker runs repeatedly until it succeeds — and `docker compose up --wait` blocks until
  every container reports healthy. That is what makes "`make up` starts all infra healthy"
  a check a machine can verify, not a hope.

- **What is Kafka's KRaft mode?** Kafka is a durable, ordered **append-only log**.
  Historically it needed a separate ZooKeeper cluster to track metadata (which broker
  leads which partition, etc.). **KRaft** folds that job into Kafka itself using an
  internal Raft consensus quorum, so a single container can act as both `broker` and
  `controller`. For local development that means one less moving part. We will lean on
  Kafka's ordering and replay guarantees heavily from Phase 4 on.

- **Why `uv`?** `uv` is a fast Python package/-project manager. It pins the interpreter
  (we target 3.12 via `.python-version`), resolves dependencies into a lockfile, and
  creates an isolated `.venv` — so every developer and CI runner gets byte-identical
  packages. `uv run <cmd>` runs a command inside that environment without manual
  activation.

- **Why separate a "pure core" from "services"?** `core/` will hold the matching engine
  and ledger rules as plain functions with **no I/O**. Pure code is trivial to unit-test
  and to reason about; all the messy parts (Kafka, Postgres, sockets) live in `services/`
  and call into the core. `mypy --strict` is enforced only on `core/` because that is
  where correctness matters most.

## Code walkthrough (read in this order)

1. **[docs/SPEC.md](../SPEC.md)** — the whole design. Everything else implements it.
2. **[docker-compose.yml](../../docker-compose.yml)** — the five infra containers and
   their health checks. Note the Kafka listener setup: `kafka:9092` for other containers,
   `localhost:29092` for tools on the host.
3. **[pyproject.toml](../../pyproject.toml)** — dependencies, and the tool config for
   ruff (lint), mypy (types; strict on `core/`) and pytest (`pythonpath=["."]` so the
   top-level packages import without an install step).
4. **[Makefile](../../Makefile)** — the command vocabulary for the whole project
   (`up`, `down`, `test`, `lint`, `typecheck`, and phase-gated stubs).
5. **[.github/workflows/ci.yml](../../.github/workflows/ci.yml)** — CI: lint, typecheck
   and unit/property tests on every push; integration/replay on pull requests.

## Design decisions and trade-offs

- **Transactional outbox (foreshadowed).** The compose file already separates Kafka from
  Postgres because the API will write to Postgres and an outbox row in one transaction,
  and a relay will publish to Kafka. See [ADR 0001](../decisions/0001-record-architecture-decisions.md)
  for how decisions are recorded.
- **Dependencies declared up front.** All runtime libraries (FastAPI, confluent-kafka,
  SQLAlchemy, Redis, …) are listed in `pyproject.toml` now, even though most are unused in
  Phase 0. This keeps the environment stable across phases. The alternative — adding them
  phase by phase — churns the lockfile more often.
- **Windows `make`.** The spec's workflow is Makefile-driven. On this Windows machine GNU
  Make was installed (via winget). A `make.ps1` wrapper is also provided so the same
  targets run without `make` at all.

## Try it yourself

```bash
make install                 # sync the Python 3.12 environment
make up                      # start infra; blocks until all 5 containers are healthy
make ps                      # every row should say "(healthy)"
make lint && make typecheck  # ruff + mypy, both clean
make test                    # 3 tests pass
make down                    # stop the stack
```

Open Grafana at http://localhost:3000 (admin/admin) and Prometheus at
http://localhost:9090 while the stack is up.

**Deliberate failure to observe:** stop Redis and watch a health check flip.

```bash
docker stop tradewire-redis
make ps        # tradewire-redis now shows "unhealthy"/exited
docker start tradewire-redis
make ps        # returns to "(healthy)" within a few seconds
```

Observed on this machine — all five containers reached healthy:

```
NAME                   STATUS
tradewire-grafana      Up (healthy)
tradewire-kafka        Up (healthy)
tradewire-postgres     Up (healthy)
tradewire-prometheus   Up (healthy)
tradewire-redis        Up (healthy)
```

And the quality gates:

```
ruff:   All checks passed!
mypy:   Success: no issues found in 9 source files
pytest: 3 passed
```

## Interview questions

1. **Why event sourcing for an exchange?** *Every state change is stored as an immutable
   event in an ordered log. The current state (order books, balances) is a projection of
   that log, so we can rebuild it exactly by replaying, audit any past state, and recover
   after crashes without losing history. For a system whose core promise is "no money is
   ever lost," an authoritative, replayable log is the natural foundation.*

2. **What does KRaft replace, and why does it matter here?** *KRaft replaces ZooKeeper as
   Kafka's metadata store, using a built-in Raft quorum. It matters mostly operationally:
   one fewer service to run and monitor. Kafka's guarantees we rely on — per-partition
   ordering, durable retention, consumer offsets — are unchanged.*

3. **Why integers for money instead of floats?** *Floating-point cannot represent most
   decimal fractions exactly, so repeated arithmetic drifts and can create or destroy
   fractions of a paisa. We store cash as integer paise and quantities as integer shares,
   making every money operation exact. Floats are banned in any money path.*

4. **How is "all infrastructure healthy" verified automatically?** *Each container in
   docker-compose declares a health check command. `docker compose up -d --wait` blocks
   until all of them report healthy or fails otherwise, so `make up` is itself the
   assertion — no separate script needed.*

5. **Why keep a pure core with no I/O?** *Pure functions are deterministic and fast to
   test: no Kafka, DB or network needed to check a matching rule. It also enforces a clean
   boundary — services orchestrate I/O and call the core — which makes the system easier
   to explain and lets the engine be rewritten (e.g. in Rust) later without touching the
   services.*

6. **Why does the API talk to Postgres and a relay talk to Kafka, rather than the API
   producing to Kafka directly?** *So a database commit and its published event can never
   diverge. The API writes the order and an "outbox" row in one transaction; a relay later
   publishes the outbox row. If the API crashes after committing, the event is still
   pending in the outbox and gets published on recovery. This is the transactional outbox
   pattern, built out in Phase 4.*

7. **What is the role of Prometheus and Grafana?** *Prometheus scrapes each service's
   `/metrics` endpoint and stores time series (latencies, lag, error rates); Grafana
   visualizes them. They let us measure the system — throughput, p99 latency, consumer
   lag, reconciliation failures — instead of guessing, which is central to this project's
   "measured performance" goal.*

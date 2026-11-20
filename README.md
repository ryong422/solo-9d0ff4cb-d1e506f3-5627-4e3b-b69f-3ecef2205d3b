# Render Farm Slot Scheduler

A small FastAPI + SQLite scheduling API for a render farm. Queued jobs get
backfilled into CPU slots that are temporarily idle, while the queue head's
earliest start time is preserved.

Interactive API docs: **http://localhost:8000/docs**

---

## Run with Docker Compose

```bash
docker compose up --build -d
# then open http://localhost:8000/docs
```

The SQLite file lives in the `scheduler-data` volume
(`SCHEDULER_DB_PATH=/data/scheduler.db`). Override the host port with
`SCHEDULER_PORT=9000 docker compose up`, or the reaper interval with the
`SCHEDULER_TICK_SECONDS` environment variable.

Stop and keep data: `docker compose down`.
Reset all data: `docker compose down -v`.

Run the tests in a container:

```bash
docker build -f Dockerfile.test -t render-scheduler-tests .
docker run --rm render-scheduler-tests
```

### Local run without Docker

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:create_app --factory --reload
pytest -q
```

`app.main:create_app` is an application factory, so it must be started with
`--factory` (the Docker image already does this).

---

## Model

* **Node** — a machine with `capacity` CPU slots.
* **Job** — submitted with a client-provided `job_id`, `required_slots`, and
  `max_duration_seconds`, optionally `depends_on` other job ids. A job leases
  *all* of its slots on **one** node; a request is never split across nodes.
* **Lease** — a running job holds its slots from `started_at` until
  `lease_expires_at` (`started_at + max_duration_seconds`). It can be
  returned early, otherwise it expires automatically.
* **Dependency** — a persisted edge `job → prerequisite`. A job may be
  dispatched only when every direct prerequisite is `completed`.
* **Queue** — jobs are ordered by submission (`seq`). Jobs that cannot start
  stay `queued`; they do not block jobs that fit except as described below.

### Scheduling policy

Every scheduling pass runs in a single `BEGIN IMMEDIATE` SQLite transaction:

1. Expire leases whose `lease_expires_at <= now`, releasing their slots.
2. Build the **ready** queue: queued jobs whose prerequisites are all
   `completed`. Jobs still waiting on a prerequisite are excluded — they
   reserve no capacity and never act as the queue head, so they cannot stall
   independent work behind them.
3. If the first ready job fits on some node right now, dispatch it (best fit:
   smallest node with enough free slots). Repeat.
4. If the ready head cannot start yet, compute its **earliest start time**
   from leases that are running right now, then walk the rest of the ready
   queue in order. A later job is dispatched only if it can start now on one
   node and its full lease ends by the head's earliest start — i.e. it
   provably does not delay the head. Jobs that fail this check keep their
   queue position.
5. If the ready head can never fit on any configured node, it has no finite
   start time to protect; it stays queued at its position, and later ready
   jobs that fit may use idle slots.

When a prerequisite completes, its successors simply become ready and rejoin
the same policy at their original `seq` position, so the normal backfill
rules apply again.

### Dependencies and batches

* `POST /jobs/batch` submits a whole group atomically. Batches may reference
  jobs in the same batch or already-existing jobs.
* Validation runs before any insert: an unknown prerequisite, a duplicate
  `job_id` (inside the batch or against the database), or a dependency cycle
  rejects the **entire batch** and nothing is queued.
* Each job exists exactly once; a job may have several prerequisites but is
  only inserted through a batch (or a single submit, which is a batch of
  one), so a cycle can only be introduced by a new batch and is detected with
  an iterative DFS before writing.
* Only `completed` counts as done. `expired` is a permanent failure: the job
  and every downstream job stay `queued` and report
  `dependency_blocked_reason = "prerequisite_expired"` with the expired ids
  in `waiting_on`. They are never dispatched automatically.
* A dependency-blocked job reports `waiting_for_prerequisites` (and the
  pending ids) while it waits.
* Edges live in the `job_dependencies` table, so chains survive a restart.
  A SQLite trigger also refuses to move a job to `running` while a direct
  prerequisite is not `completed`.

Notes:

* Best-fit packing means a job takes the smallest node that can hold it, so
  large jobs keep large nodes available.
* A job larger than every node stays queued and its head estimate reports
  `insufficient_capacity`; increasing a node's capacity dispatches it.
* Node capacity can be changed at any time, but not below the slots currently
  leased on that node (`409`).

### Concurrency and failure handling

* In-process: every read-modify-write goes through a process-wide `RLock`.
* Across processes: `BEGIN IMMEDIATE` serialises scheduling passes
  (`busy_timeout=30s`), and the allocation `UPDATE ... WHERE status='queued'`
  is guarded by its row count.
* Database triggers reject any running row that would exceed node capacity,
  and any capacity shrink below current usage — a second safety net behind
  the scheduler's accounting.
* Each dispatch pass is a single transaction that includes the expiry sweep.
  If anything raises, the transaction rolls back: queue order, statuses, and
  occupancy are exactly as before, and the next tick/request retries. A
  failed dispatch never leaves a half-written allocation or a freed slot
  without its replacement.
* Releases are committed before the follow-up dispatch pass, so a dispatch
  failure cannot undo a successful release.
* Duplicate `job_id` submissions return `409`; the unique constraint is the
  final arbiter under concurrent submissions.
* Batch submission is one transaction: validation (unknown prerequisite,
  duplicate, cycle) and all inserts either all succeed or all roll back.
* Dependency dispatch is checked inside the same scheduling transaction, and
  a SQLite trigger is a second safety net against writing a running row whose
  prerequisites are not complete.

---

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/nodes` | Create or update a node's slot capacity |
| `GET` | `/nodes` | List nodes with used/free slots |
| `GET` | `/nodes/{node_id}` | One node's capacity and usage |
| `POST` | `/jobs` | Submit a job (dispatches immediately if possible) |
| `POST` | `/jobs/batch` | Submit a group atomically, with optional prerequisites |
| `GET` | `/jobs?status=` | List jobs in submission order |
| `GET` | `/jobs/{job_id}` | Status, node, lease expiry, prerequisites |
| `POST` | `/jobs/{job_id}/release` | Return a running lease early |
| `GET` | `/queue/head` | Queue head's estimated earliest start |
| `GET` | `/queue` | Queued jobs plus the head estimate |
| `POST` | `/admin/tick` | Expire due leases and re-dispatch now |
| `GET` | `/healthz` | Liveness + database check |

### Example walkthrough

```bash
# One node with six slots
curl -s -X POST localhost:8000/nodes \
  -H 'content-type: application/json' \
  -d '{"node_id":"farm-1","capacity":6}'

# A job that will hold 2 slots for two minutes
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"job_id":"plate-001","required_slots":2,"max_duration_seconds":120}'

# Queue head needs 5 slots: it must wait for plate-001 to release its 2
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"job_id":"plate-002","required_slots":5,"max_duration_seconds":30}'

# The head's ETA (about 120s away)
curl -s localhost:8000/queue/head

# A 2-slot / 5s backfill runs now: it is done long before the head can start
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"job_id":"preview-001","required_slots":2,"max_duration_seconds":5}'

# A 4-slot / 30s job is *not* dispatched: it would still hold slots when the
# head could start, delaying it.
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"job_id":"preview-002","required_slots":4,"max_duration_seconds":30}'

# Return the blocker early; plate-002 starts immediately
curl -s -X POST localhost:8000/jobs/plate-001/release
curl -s localhost:8000/jobs/plate-002   # status: running, node: farm-1
```

`GET /queue/head` returns:

```json
{
  "head": {"job_id": "plate-002", "required_slots": 5, "status": "queued",
           "queue_position": 1, "...": "..."},
  "earliest_start_at": "2026-11-20T12:02:00.123456Z",
  "earliest_start_in_seconds": 119.8,
  "blocked_reason": "waiting_for_free_slots"
}
```

`blocked_reason` is one of `waiting_for_free_slots`,
`insufficient_capacity` (no node is large enough), or
`no_nodes_configured`; it is `null` when the head is not blocked. If no
queued job is ready, the first queued job is shown together with
`waiting_for_prerequisites` or `prerequisite_expired`.

### Dependency walkthrough

```bash
# Three-stage pipeline submitted as one group.
curl -s -X POST localhost:8000/jobs/batch \
  -H 'content-type: application/json' \
  -d '{"jobs":[
        {"job_id":"sim","required_slots":2,"max_duration_seconds":20},
        {"job_id":"render","required_slots":2,"max_duration_seconds":10,
         "depends_on":["sim"]},
        {"job_id":"comp","required_slots":2,"max_duration_seconds":10,
         "depends_on":["render"]}
      ]}'

# sim runs; render and comp are queued with a blocking reason
curl -s localhost:8000/jobs/render
# {"status":"queued","depends_on":["sim"],
#  "dependency_blocked_reason":"waiting_for_prerequisites",
#  "waiting_on":["sim"], ...}

# Finish sim: render becomes dispatchable immediately
curl -s -X POST localhost:8000/jobs/sim/release
curl -s localhost:8000/jobs/render   # status: running

# If sim instead expires, render and comp stay queued forever:
# "dependency_blocked_reason":"prerequisite_expired",
# "waiting_on":["sim"]

# A cycle (or an unknown prerequisite) rejects the whole batch:
curl -s -X POST localhost:8000/jobs/batch \
  -H 'content-type: application/json' \
  -d '{"jobs":[
        {"job_id":"a","required_slots":1,"max_duration_seconds":5,
         "depends_on":["b"]},
        {"job_id":"b","required_slots":1,"max_duration_seconds":5,
         "depends_on":["a"]}
      ]}'
# 409 {"detail":"dependency cycle detected: a -> b -> a"}
```

---

## Implementation map

```
app/db.py          SQLite schema, transactions, invariant triggers,
                   job_dependencies edges
app/scheduler.py   FIFO + backfill policy, leases, expiry, dependencies
app/models.py      Pydantic request/response models (drives /docs)
app/main.py        FastAPI routes, error mapping, background reaper
tests/             59 tests: policy, leases, rollback, concurrency, HTTP, SQL,
                   dependency batches, cycles, restart persistence
Dockerfile         production image (non-root, healthcheck)
Dockerfile.test    image that runs pytest
docker-compose.yml single service + named volume for the SQLite file
```

The background reaper wakes every `SCHEDULER_TICK_SECONDS` and runs the same
scheduling pass; every API read also runs a pass first, so the reported state
is current even with a long tick interval.

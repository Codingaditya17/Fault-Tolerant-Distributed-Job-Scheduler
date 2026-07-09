# Fault-Tolerant Distributed Job Scheduler

A distributed task scheduling system written in Go. Clients submit jobs with a future execution time; the system stores them in PostgreSQL, dispatches them to a pool of workers at the right moment via gRPC, and tracks every lifecycle transition — queued, picked, started, completed, or failed — back in the database. Workers are monitored with periodic heartbeats and automatically deregistered if they go silent.

---

## Table of Contents

1. [Why This Exists](#1-why-this-exists)
2. [Architecture Overview](#2-architecture-overview)
3. [Component Deep-Dive](#3-component-deep-dive)
   - [Scheduler Server](#31-scheduler-server-httpcmd-port-8081)
   - [Coordinator Server](#32-coordinator-server-grpccmd-port-8080)
   - [Worker Server](#33-worker-server-grpc-dynamic-port)
   - [PostgreSQL Database](#34-postgresql-database-port-5432)
4. [Data Flow — Step by Step](#4-data-flow--step-by-step)
5. [Database Schema](#5-database-schema)
6. [gRPC API Reference](#6-grpc-api-reference)
7. [HTTP API Reference](#7-http-api-reference)
8. [Heartbeat & Failover Mechanics](#8-heartbeat--failover-mechanics)
9. [Round-Robin Load Balancing](#9-round-robin-load-balancing)
10. [Worker Concurrency Model](#10-worker-concurrency-model)
11. [Configuration & Environment Variables](#11-configuration--environment-variables)
12. [Running the Project](#12-running-the-project)
    - [With Docker Compose](#121-with-docker-compose)
    - [Running Locally (without Docker)](#122-running-locally-without-docker)
13. [Running Tests](#13-running-tests)
14. [Project Structure](#14-project-structure)
15. [Design Decisions & Trade-offs](#15-design-decisions--trade-offs)
16. [Known Limitations](#16-known-limitations)

---

## 1. Why This Exists

Most job queues require you to submit a job for *immediate* execution. This system is purpose-built for *scheduled* execution — a client says "run this command at 3:00 PM tomorrow" and the system guarantees it runs at that time, even if worker nodes crash and restart in between.

The core problems it solves:

- **Scheduled dispatch** — jobs are stored with a `scheduled_at` timestamp and only dispatched when that time arrives.
- **At-least-once delivery from the DB** — a `FOR UPDATE SKIP LOCKED` query ensures that even with multiple coordinator instances, each scheduled task is picked up exactly once.
- **Fault tolerance** — if a worker stops sending heartbeats, it is automatically removed from the routing pool so no new jobs are sent to it.
- **Full lifecycle observability** — every state transition (queued → picked → started → completed/failed) is timestamped and queryable via HTTP.

---

## 2. Architecture Overview

![Architecture Diagram](diagram/Diag.jpeg)

The system has four moving parts:

```
Client
  │
  │  HTTP POST /schedule
  ▼
Scheduler Server (port 8081)
  │
  │  INSERT INTO tasks
  ▼
PostgreSQL (port 5432)
  ▲                    ▲
  │  SELECT (poll)     │  UPDATE task status
  │                    │
Coordinator Server (port 8080)
  │
  │  gRPC SubmitTask  (round-robin)
  ├──────────────────► Worker 1
  ├──────────────────► Worker 2
  └──────────────────► Worker 3
        │
        │  gRPC UpdateTaskStatus  (back to coordinator)
        └─────────────────────────────────────────────►
```

**Legend (from the diagram):**
- Solid lines = HTTP calls
- Dashed lines = gRPC calls

The Scheduler and Coordinator are intentionally separate services. The Scheduler is the public-facing HTTP API — it validates input and writes to Postgres. The Coordinator owns all worker management and dispatch logic. This separation means the HTTP layer can be scaled or replaced without touching the dispatch engine.

---

## 3. Component Deep-Dive

### 3.1 Scheduler Server (HTTP — port 8081)

**File:** [pkg/scheduler/scheduler.go](pkg/scheduler/scheduler.go)
**Entry point:** [cmd/scheduler/main.go](cmd/scheduler/main.go)

The Scheduler is a plain Go `net/http` server with two routes:

| Route | Method | Purpose |
|---|---|---|
| `/schedule` | POST | Accept a new job, write it to the DB |
| `/status/` | GET | Return the current lifecycle state of a job |

**What it does on a schedule request:**
1. Decodes the JSON body — expects `command` (string) and `scheduled_at` (ISO 8601 / RFC3339 timestamp).
2. Parses the timestamp with `time.Parse(time.RFC3339, ...)`.
3. Inserts a row into the `tasks` table with `INSERT INTO tasks (command, scheduled_at) VALUES ($1, $2) RETURNING id`.
4. Returns the auto-generated UUID task ID to the client.

The Scheduler **never talks to workers directly**. It only writes to Postgres and reads back status. The Coordinator handles all worker communication.

**Default port:** `:8081` (overridable with `-scheduler_port` flag)

---

### 3.2 Coordinator Server (gRPC — port 8080)

**File:** [pkg/coordinator/coordinator.go](pkg/coordinator/coordinator.go)
**Entry point:** [cmd/coordinator/main.go](cmd/coordinator/main.go)

The Coordinator is the brain of the system. It runs three concurrent loops:

#### Loop 1 — gRPC Server
Listens for incoming connections from:
- Workers sending heartbeats (`SendHeartbeat`)
- Clients submitting direct tasks (`SubmitTask`)
- Workers reporting job status (`UpdateTaskStatus`)

#### Loop 2 — Database Scanner (`scanDatabase`)
Polls the database every **10 seconds** (`scanInterval = 10 * time.Second`) looking for tasks whose `scheduled_at` is within the next 30 seconds and have not been picked yet:

```sql
SELECT id, command
FROM tasks
WHERE scheduled_at < (NOW() + INTERVAL '30 seconds')
  AND picked_at IS NULL
ORDER BY scheduled_at
FOR UPDATE SKIP LOCKED
```

The `FOR UPDATE SKIP LOCKED` is critical — it means that if two coordinator instances run simultaneously, they will never dispatch the same task twice. Each task row is locked for the duration of the transaction.

For every task found, it:
1. Calls `submitTaskToWorker` (which does the round-robin selection).
2. On success, updates `picked_at = NOW()` in the same transaction.
3. Commits atomically — if the commit fails, `picked_at` is never set and the task will be picked up in the next scan cycle.

#### Loop 3 — Worker Pool Manager (`manageWorkerPool`)
Runs every **5 seconds** (`maxHeartbeatMisses * heartbeatInterval = 1 * 5s`) and calls `removeInactiveWorkers`. Any worker with `heartbeatMisses > 1` (i.e., it has missed more than one check cycle) is removed from the pool and its gRPC connection is closed.

**Default port:** `:8080` (overridable with `-coordinator_port` flag)

---

### 3.3 Worker Server (gRPC — dynamic port)

**File:** [pkg/worker/worker.go](pkg/worker/worker.go)
**Entry point:** [cmd/worker/main.go](cmd/worker/main.go)

Each Worker is a self-registering gRPC server. On startup it:
1. Starts a pool of **5 goroutines** (`workerPoolSize = 5`) all reading from a shared buffered channel (capacity 100).
2. Dials the Coordinator's gRPC address and blocks until connected.
3. Starts a periodic heartbeat goroutine that fires every **5 seconds**.
4. Starts its own gRPC server on a random available port (or a specified port).

**Self-registration via heartbeat:**

The first heartbeat is how a worker announces itself. When the Coordinator receives a `SendHeartbeat` from an unknown `workerId`, it opens a reverse gRPC connection back to the worker's address and adds it to the pool. There is no separate registration RPC — heartbeat serves as both registration and keepalive.

**Task processing:**

When the Coordinator dispatches a task via gRPC `SubmitTask`:
1. The Worker stores the task in its `ReceivedTasks` map.
2. Pushes it onto the `taskQueue` channel.
3. Returns immediately with `success: true` (the task is *accepted*, not yet *processed*).

A worker goroutine from the pool picks it up from the channel, sends `UpdateTaskStatus(STARTED)` to the Coordinator, runs `processTask` (currently a 5-second sleep simulating real work), then sends `UpdateTaskStatus(COMPLETE)`.

**Worker address resolution:**

The worker's advertised address is controlled by the `WORKER_ADDRESS` environment variable. In Docker this is set to the service name (`worker`) so the Coordinator can reach it by DNS. If not set, it falls back to the actual listener address.

**Default port:** none — if `-worker_port` is empty, the OS assigns a free port automatically.

---

### 3.4 PostgreSQL Database (port 5432)

**Schema file:** [pkg/db/setup.sql](pkg/db/setup.sql)
**Dockerfile:** [postgres-dockerfile](postgres-dockerfile)

Postgres serves as the single source of truth. It stores every task and its full lifecycle timeline. Both the Scheduler (writes) and Coordinator (reads + updates) connect via connection pools (`pgxpool`).

Connection retry logic in `common.ConnectToDatabase` retries up to **5 times** with a **5-second** delay between attempts — important for Docker startup ordering where Postgres may not be ready immediately.

---

## 4. Data Flow — Step by Step

Here is the complete journey of a single task from client to completion:

```
Step 1:  Client sends HTTP POST to Scheduler:
         { "command": "echo hello", "scheduled_at": "2024-06-01T15:00:00Z" }

Step 2:  Scheduler inserts into PostgreSQL:
         tasks row: { id: <uuid>, command: "echo hello", scheduled_at: "2024-06-01T15:00:00Z",
                      picked_at: NULL, started_at: NULL, completed_at: NULL, failed_at: NULL }

Step 3:  Scheduler returns to client:
         { "task_id": "<uuid>", "command": "echo hello", "scheduled_at": 1717250400 }

Step 4:  Coordinator's DB scanner runs (every 10s). At 14:59:30 UTC it finds the task
         (within 30s window). Locks the row with FOR UPDATE SKIP LOCKED.

Step 5:  Coordinator calls getNextWorker() → round-robin selects Worker N.
         Sends gRPC SubmitTask({ task_id: "<uuid>", data: "echo hello" }) to Worker N.

Step 6:  Worker N responds { success: true }. Coordinator updates picked_at = NOW().
         Transaction commits.

Step 7:  Worker N pushes task onto internal taskQueue channel.

Step 8:  A goroutine from Worker N's pool dequeues it. Sends gRPC UpdateTaskStatus(STARTED)
         to Coordinator. Coordinator writes started_at to DB.

Step 9:  Worker processes the task (currently simulated as a 5-second sleep).

Step 10: Worker sends gRPC UpdateTaskStatus(COMPLETE) to Coordinator.
         Coordinator writes completed_at to DB.

Step 11: Client polls GET /status?task_id=<uuid>.
         Scheduler queries DB, returns full timeline:
         { picked_at: "...", started_at: "...", completed_at: "..." }
```

---

## 5. Database Schema

```sql
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE tasks (
    id           UUID      PRIMARY KEY DEFAULT uuid_generate_v4(),
    command      TEXT      NOT NULL,
    scheduled_at TIMESTAMP NOT NULL,
    picked_at    TIMESTAMP,           -- set when coordinator claims the task
    started_at   TIMESTAMP,           -- set when a worker begins execution
    completed_at TIMESTAMP,           -- set on success
    failed_at    TIMESTAMP            -- set on failure (schema exists; not yet written by code)
);

CREATE INDEX idx_tasks_scheduled_at ON tasks (scheduled_at);
```

**Column semantics:**

| Column | Written By | Meaning |
|---|---|---|
| `id` | PostgreSQL (auto) | Unique task identity |
| `command` | Scheduler | The payload/command string |
| `scheduled_at` | Scheduler | When the task should run |
| `picked_at` | Coordinator | When the coordinator claimed and dispatched it |
| `started_at` | Worker → Coordinator | When a worker goroutine began processing |
| `completed_at` | Worker → Coordinator | When processing finished successfully |
| `failed_at` | (schema only — never written) | Intended for failure recording |

The index on `scheduled_at` exists specifically to make the coordinator's polling query (`WHERE scheduled_at < NOW() + INTERVAL '30 seconds' AND picked_at IS NULL`) fast at scale.

---

## 6. gRPC API Reference

**Proto file:** [pkg/grpcapi/api.proto](pkg/grpcapi/api.proto)

### Service: `WorkerService`

Implemented by each Worker. The Coordinator is the client.

#### `SubmitTask`

```protobuf
rpc SubmitTask (TaskRequest) returns (TaskResponse) {}

message TaskRequest {
  string task_id = 1;
  string data    = 2;   // the command/payload
}

message TaskResponse {
  string task_id = 1;
  string message = 2;
  bool   success = 3;
}
```

The worker returns immediately with `success: true` as soon as the task is accepted into the queue. It does **not** wait for execution to complete.

---

### Service: `CoordinatorService`

Implemented by the Coordinator. Workers and clients are callers.

#### `SubmitTask`

```protobuf
rpc SubmitTask (ClientTaskRequest) returns (ClientTaskResponse) {}

message ClientTaskRequest {
  string data = 1;
}

message ClientTaskResponse {
  string message = 2;
  string task_id = 3;
}
```

Direct task submission (bypasses the Scheduler and DB scheduling). The Coordinator immediately round-robins to an available worker.

#### `SendHeartbeat`

```protobuf
rpc SendHeartbeat (HeartbeatRequest) returns (HeartbeatResponse) {}

message HeartbeatRequest {
  uint32 workerId = 1;
  string address  = 2;   // the gRPC address the coordinator should dial back to
}

message HeartbeatResponse {
  bool acknowledged = 1;
}
```

Workers call this every 5 seconds. First call from a new `workerId` triggers registration — the Coordinator dials back to `address` and opens a persistent gRPC connection to that worker.

#### `UpdateTaskStatus`

```protobuf
rpc UpdateTaskStatus (UpdateTaskStatusRequest) returns (UpdateTaskStatusResponse) {}

message UpdateTaskStatusRequest {
  string     task_id      = 1;
  TaskStatus status       = 2;
  int64      started_at   = 3;   // Unix timestamp
  int64      completed_at = 4;   // Unix timestamp
  int64      failed_at    = 5;   // Unix timestamp
}

message UpdateTaskStatusResponse {
  bool success = 1;
}

enum TaskStatus {
  QUEUED    = 0;
  STARTED   = 1;
  COMPLETE  = 2;
  FAILED    = 3;
}
```

Workers call this to report lifecycle transitions. The Coordinator maps the status to the appropriate DB column and issues an `UPDATE tasks SET <column> = $1 WHERE id = $2`.

---

## 7. HTTP API Reference

**Base URL:** `http://localhost:8081`

### `POST /schedule` — Submit a Scheduled Task

**Request body:**

```json
{
  "command": "echo hello world",
  "scheduled_at": "2024-06-01T15:00:00Z"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `command` | string | Yes | The task payload to be executed |
| `scheduled_at` | string | Yes | RFC3339 / ISO 8601 timestamp for when to run |

**Success response (200):**

```json
{
  "command": "echo hello world",
  "scheduled_at": 1717250400,
  "task_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Example:**

```bash
curl -X POST http://localhost:8081/schedule \
  -H "Content-Type: application/json" \
  -d '{"command": "echo hello", "scheduled_at": "2024-06-01T15:00:00Z"}'
```

---

### `GET /status?task_id=<uuid>` — Query Task Status

**Query parameter:** `task_id` (UUID string, required)

**Success response (200):**

```json
{
  "task_id": "550e8400-e29b-41d4-a716-446655440000",
  "command": "echo hello world",
  "scheduled_at": "2024-06-01 15:00:00 +0000 UTC",
  "picked_at": "2024-06-01 14:59:31 +0000 UTC",
  "started_at": "2024-06-01 14:59:31 +0000 UTC",
  "completed_at": "2024-06-01 14:59:36 +0000 UTC"
}
```

Fields that are not yet set (e.g., `completed_at` if still running) are omitted from the response.

**Example:**

```bash
curl "http://localhost:8081/status?task_id=550e8400-e29b-41d4-a716-446655440000"
```

---

## 8. Heartbeat & Failover Mechanics

The heartbeat system is what makes the cluster fault-tolerant. Here is the exact behavior from the code:

### Constants

```go
// pkg/common/common.go
const DefaultHeartbeat = 5 * time.Second

// pkg/coordinator/coordinator.go
const defaultMaxMisses = 1
```

### Timeline

```
t=0s   Worker starts → dials coordinator → starts sending heartbeats
t=5s   Heartbeat #1 → Coordinator resets heartbeatMisses = 0 (first heartbeat also registers the worker)
t=10s  Heartbeat #2 → heartbeatMisses = 0

       [ Worker crashes / network dies ]

t=15s  No heartbeat. manageWorkerPool fires (every 5s). heartbeatMisses is now 1.
       1 > maxHeartbeatMisses(1)? No. Worker stays in pool. Misses incremented to 1.

       Wait — let's trace exactly. On each manageWorkerPool tick:
         - If heartbeatMisses > maxHeartbeatMisses (> 1): REMOVE
         - Else: heartbeatMisses++

t=15s  Tick #1: misses=0 → not > 1 → misses becomes 1
t=20s  Tick #2: misses=1 → not > 1 → misses becomes 2
t=25s  Tick #3: misses=2 → 2 > 1 → WORKER REMOVED
```

**What happens on removal:**

```go
worker.grpcConnection.Close()             // close the reverse connection to the worker
delete(s.WorkerPool, workerID)            // remove from pool map
s.WorkerPoolKeys = rebuild(s.WorkerPool)  // rebuild the round-robin key slice
```

After removal, the round-robin index continues from where it was, now over the smaller pool. Any tasks that were in-flight to the dead worker are **not** re-dispatched — they are lost (see Known Limitations).

### Worker Re-registration

If a crashed worker restarts, its next heartbeat will have a new `workerId` (generated by `uuid.New().ID()` on startup), so the Coordinator treats it as a brand new worker and registers it fresh.

---

## 9. Round-Robin Load Balancing

The Coordinator maintains an ordered slice of worker IDs (`WorkerPoolKeys`) and a monotonically incrementing counter (`roundRobinIndex`):

```go
func (s *CoordinatorServer) getNextWorker() *workerInfo {
    s.WorkerPoolKeysMutex.RLock()
    defer s.WorkerPoolKeysMutex.RUnlock()

    workerCount := len(s.WorkerPoolKeys)
    if workerCount == 0 {
        return nil
    }

    worker := s.WorkerPool[s.WorkerPoolKeys[s.roundRobinIndex%uint32(workerCount)]]
    s.roundRobinIndex++
    return worker
}
```

**Properties:**
- With N workers, tasks are distributed as: worker[0], worker[1], ..., worker[N-1], worker[0], ...
- The counter never resets — it overflows at `uint32` max (~4 billion dispatches), wrapping naturally.
- When a worker is added or removed, `WorkerPoolKeys` is fully rebuilt. The round-robin index is **not** reset, so the next dispatch picks up from wherever the counter is modulo the new pool size.
- The key ordering in `WorkerPoolKeys` is determined by Go's map iteration order (non-deterministic), so "worker 0 gets tasks first" is not guaranteed across restarts.

The integration test `TestTaskLoadBalancingOverWorkers` verifies this: it starts 4 workers, submits 8 tasks, and asserts each worker received exactly 2 tasks.

---

## 10. Worker Concurrency Model

Each Worker process runs this concurrency model:

```
                        ┌─────────────────────────────────┐
                        │           WorkerServer           │
                        │                                  │
  gRPC SubmitTask ────► │  SubmitTask() handler            │
                        │    → taskQueue <- req            │
                        │                                  │
                        │  taskQueue (buffered, cap=100)   │
                        │       ▼   ▼   ▼   ▼   ▼          │
                        │      [G1][G2][G3][G4][G5]        │  5 goroutines (workerPoolSize)
                        │       │                          │
                        │  each goroutine:                 │
                        │    UpdateTaskStatus(STARTED)     │
                        │    processTask() [5s sleep]      │
                        │    UpdateTaskStatus(COMPLETE)    │
                        │                                  │
                        │  periodicHeartbeat goroutine     │  every 5s
                        └─────────────────────────────────┘
```

**Key numbers:**
- `workerPoolSize = 5` — goroutines processing tasks concurrently per worker process
- `taskQueue` capacity = `100` — tasks buffered before `SubmitTask` gRPC call blocks
- `taskProcessTime = 5 * time.Second` — simulated work duration (placeholder for real work)

**Backpressure:** If more than 100 tasks are dispatched to a worker before its goroutines can drain the queue, the `w.taskQueue <- req` send in `SubmitTask` will block. The Coordinator's gRPC call will then time out or block, and the task dispatch will fail with an error logged as `"Failed to submit task"`. The task's `picked_at` will not be updated and it will be retried on the next scan cycle.

---

## 11. Configuration & Environment Variables

All configuration is via environment variables (for Docker) or CLI flags (for local runs).

### Environment Variables

| Variable | Used By | Required | Description |
|---|---|---|---|
| `POSTGRES_USER` | Scheduler, Coordinator | Yes | PostgreSQL username |
| `POSTGRES_PASSWORD` | Scheduler, Coordinator | Yes | PostgreSQL password |
| `POSTGRES_DB` | Scheduler, Coordinator | Yes | Database name |
| `POSTGRES_HOST` | Scheduler, Coordinator | No | Hostname (default: `localhost`) |
| `WORKER_ADDRESS` | Worker | No | Hostname workers advertise to coordinator (default: listener address) |

### CLI Flags

| Binary | Flag | Default | Description |
|---|---|---|---|
| `coordinator` | `-coordinator_port` | `:8080` | gRPC listen address |
| `scheduler` | `-scheduler_port` | `:8081` | HTTP listen address |
| `worker` | `-worker_port` | `` (empty) | gRPC listen port; empty = OS-assigned |
| `worker` | `-coordinator` | `:8080` | Coordinator address to connect to |

### Docker Compose `.env` File

Create a `.env` file in the project root before running with Docker Compose:

```env
POSTGRES_DB=scheduler
POSTGRES_USER=postgres
POSTGRES_PASSWORD=yourpassword
```

---

## 12. Running the Project

### 12.1 With Docker Compose

**Prerequisites:** Docker and Docker Compose installed.

```bash
# 1. Clone the repo
git clone <repo-url>
cd scheduler

# 2. Create the .env file
cat > .env << EOF
POSTGRES_DB=scheduler
POSTGRES_USER=postgres
POSTGRES_PASSWORD=yourpassword
EOF

# 3. Build and start all services
docker compose up --build

# 4. The following ports will be available:
#    - Scheduler HTTP API: http://localhost:8081
#    - Coordinator gRPC:   localhost:8080
#    - PostgreSQL:         localhost:5432
```

**Stopping:**

```bash
docker compose down           # stop and remove containers
docker compose down -v        # also remove the postgres data volume
```

**Scaling workers** (docker compose does not have a `replicas` key configured, but you can scale manually):

```bash
docker compose up --scale worker=3 --build
```

---

### 12.2 Running Locally (without Docker)

**Prerequisites:** Go 1.21+, a running PostgreSQL instance, `protoc` with the Go gRPC plugin (only needed if you modify the proto file).

```bash
# 1. Start PostgreSQL and create the database
psql -U postgres -c "CREATE DATABASE scheduler;"
psql -U postgres -d scheduler -f pkg/db/setup.sql

# 2. Set environment variables
export POSTGRES_USER=postgres
export POSTGRES_PASSWORD=yourpassword
export POSTGRES_DB=scheduler
export POSTGRES_HOST=localhost

# 3. Start the Coordinator (terminal 1)
go run ./cmd/coordinator -coordinator_port=:8080

# 4. Start the Scheduler (terminal 2)
go run ./cmd/scheduler -scheduler_port=:8081

# 5. Start one or more Workers (terminal 3, 4, ...)
go run ./cmd/worker -coordinator=:8080

# 6. Submit a task
curl -X POST http://localhost:8081/schedule \
  -H "Content-Type: application/json" \
  -d '{"command": "echo hello", "scheduled_at": "2024-01-01T00:00:00Z"}'

# 7. Check task status
curl "http://localhost:8081/status?task_id=<uuid-from-step-6>"
```

**Regenerating gRPC code** (only needed after editing `api.proto`):

```bash
bash pkg/grpcapi/build.sh
```

---

## 13. Running Tests

The integration tests spin up real in-process coordinator, scheduler, and worker instances, and use [testcontainers-go](https://github.com/testcontainers/testcontainers-go) to launch a real PostgreSQL container.

**Prerequisites:** Docker must be running (for the test Postgres container). Build the Postgres image first:

```bash
docker build -t scheduler-postgres -f postgres-dockerfile .
```

**Run all tests:**

```bash
go test ./tests/... -v
```

**What the tests cover:**

| Test | Workers | What It Proves |
|---|---|---|
| `TestE2ESuccess` | 2 | Full lifecycle: schedule → picked → started → completed |
| `TestWorkersNotAvailable` | 2 (then stopped) | Coordinator returns `no workers available` after all workers deregister |
| `TestCoordinatorFailoverForInactiveWorkers` | 2 (1 stopped) | After one worker stops, coordinator removes it and routes all 4 subsequent tasks to the surviving worker |
| `TestTaskLoadBalancingOverWorkers` | 4 | 8 tasks dispatched → exactly 2 tasks per worker (proves round-robin) |

**Test timeouts:**
- `TestE2ESuccess`: 20-second condition wait
- `TestWorkersNotAvailable`: 20-second condition wait (poll interval = `DefaultHeartbeat` = 5s)
- `TestCoordinatorFailoverForInactiveWorkers`: 20-second wait for deregistration, 10-second wait for task routing
- `TestTaskLoadBalancingOverWorkers`: 5-second condition wait

---

## 14. Project Structure

```
scheduler/
├── cmd/
│   ├── coordinator/
│   │   └── main.go          # Coordinator binary entry point
│   ├── scheduler/
│   │   └── main.go          # Scheduler binary entry point
│   └── worker/
│       └── main.go          # Worker binary entry point
│
├── pkg/
│   ├── common/
│   │   └── common.go        # Shared constants (DefaultHeartbeat=5s), DB connection helper
│   ├── coordinator/
│   │   └── coordinator.go   # Core: worker pool, round-robin, DB scanner, heartbeat manager
│   ├── db/
│   │   └── setup.sql        # PostgreSQL schema (tasks table + index)
│   ├── grpcapi/
│   │   ├── api.proto        # gRPC service definitions (source of truth)
│   │   └── build.sh         # Script to regenerate Go code from proto
│   ├── scheduler/
│   │   └── scheduler.go     # HTTP server: /schedule and /status endpoints
│   └── worker/
│       └── worker.go        # Worker goroutine pool, heartbeat, task processing
│
├── tests/
│   ├── integration_test.go  # End-to-end tests: E2E, failover, load balancing
│   └── test_utils.go        # Cluster launcher, test helpers, WaitForCondition
│
├── diagram/
│   └── Diag.jpeg            # Architecture diagram
│
├── coordinator-dockerfile   # Dockerfile for coordinator binary
├── scheduler-dockerfile     # Dockerfile for scheduler binary
├── worker-dockerfile        # Dockerfile for worker binary
├── postgres-dockerfile      # Dockerfile for PostgreSQL with schema pre-loaded
├── docker-compose.yml       # Orchestrates all 4 services
├── go.mod
└── go.sum
```

---

## 15. Design Decisions & Trade-offs

### Why separate Scheduler and Coordinator?

The Scheduler is the public HTTP API. The Coordinator owns all the distributed coordination logic. Separating them means:
- The HTTP API can be put behind a load balancer without introducing split-brain issues in task dispatch.
- The Coordinator can be made multi-instance safe (the `FOR UPDATE SKIP LOCKED` query already handles this).
- Each service can be scaled independently.

### Why poll the database instead of using a message queue?

Polling with `FOR UPDATE SKIP LOCKED` is simpler to operate than introducing a message broker (Kafka, RabbitMQ, etc.). It provides at-most-once dispatch per task (enforced by `picked_at IS NULL` + the lock), and PostgreSQL is already a required dependency. The trade-off is latency: a task may wait up to `scanInterval` (10 seconds) before being dispatched.

### Why gRPC instead of HTTP between services?

gRPC provides strongly-typed contracts (via protobuf), efficient binary framing, and built-in streaming support for future use. The proto file ([api.proto](pkg/grpcapi/api.proto)) acts as the canonical API contract between services.

### Why round-robin instead of least-loaded?

Round-robin is stateless and requires no load tracking. For a homogeneous worker pool doing uniform work, it distributes evenly without any overhead. Least-loaded would require workers to report their queue depth back to the coordinator, adding complexity and coordination overhead.

### Why is `WorkerPoolKeys` a separate slice?

Go maps have non-deterministic iteration order. To implement round-robin (`index % len`), the coordinator needs a stable, ordered sequence of worker IDs. `WorkerPoolKeys` is that stable slice. It is rebuilt every time the pool changes (worker added or removed).

---

## 16. Known Limitations

These are not bugs — they are explicit trade-offs or incomplete features that are documented from reading the code directly.

| # | Limitation | Where in Code | Impact |
|---|---|---|---|
| 1 | **No retry on task failure** | `worker.go:222-226` — only `STARTED` and `COMPLETE` are ever sent; `FAILED` status exists but is never used | A task that errors during processing is silently marked complete |
| 2 | **Tasks lost if worker dies mid-execution** | No re-enqueue path exists in coordinator or scheduler | In-flight tasks on a dead worker are gone |
| 3 | **`failed_at` column never written** | `worker.go` never calls `UpdateTaskStatus(FAILED)` | The `failed_at` column in the DB schema is always NULL |
| 4 | **No authentication on any endpoint** | gRPC uses `insecure.NewCredentials()`; HTTP has no auth | All services are fully open |
| 5 | **Single worker service in docker-compose** | `docker-compose.yml:44` — no `replicas` or `scale` | Default deployment has exactly 1 worker process |
| 6 | **DB scanner has 10s polling lag** | `scanInterval = 10 * time.Second` | Tasks may be dispatched up to 10 seconds late |
| 7 | **Worker ID changes on restart** | `uuid.New().ID()` called in `NewServer()` | Restarted workers appear as new workers; old entry persists until heartbeat timeout |
| 8 | **`roundRobinIndex` is not mutex-protected** | `coordinator.go:203-204` — read and write of `roundRobinIndex` is outside any lock | Concurrent dispatches (from the DB scanner and direct gRPC calls) can race on this counter |
| 9 | **No graceful task drain on worker shutdown** | `worker.Stop()` cancels the context, which causes worker goroutines to exit immediately | Tasks queued in `taskQueue` at shutdown time are dropped |
| 10 | **`processTask` is a stub** | `worker.go:243-247` — just `time.Sleep(5 * time.Second)` | No actual command execution is implemented |

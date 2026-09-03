# Task Dispatcher — MongoDB Consumer-Group POC

Validates the "Kafka consumer group" pattern using MongoDB change streams.
Multiple agent instances (threads) compete to process jobs from a shared
`jobQueue` collection. Only one agent claims each job — guaranteed by an
atomic `findOneAndUpdate` CAS. Agents can be added or removed at runtime
with no restarts or configuration changes.

**What this proves:**
1. One job is processed by exactly **one** agent (no duplicate processing).
2. Agents can be added and removed **dynamically** without touching config.

---

## Prerequisites

| Requirement | Version |
|---|---|
| Java | 17+ |
| Maven | 3.8+ |
| MongoDB | 5.0+ (replica set or Atlas — change streams require a replica set) |

---

## Setup

### 1. Configure

```bash
# Copy the template
cp scripts-java/.env.example scripts-java/.env

# Edit .env and set your MongoDB connection string
#   MONGODB_URI="mongodb+srv://<user>:<password>@<cluster>.mongodb.net/..."
```

> `.env` is git-ignored. Your credentials never leave your machine.

### 2. Build

`scripts-java` depends on the `agent-session` module, so build from the repo root
(the reactor builds `agent-session` first):

```bash
mvn -q -pl scripts-java -am package    # from the repo root
```

The shaded JAR is written to `scripts-java/target/verify-demo.jar`.  
You only need to rebuild after code changes. The run script handles this automatically.

### 3. Run

```bash
scripts-java/run-dispatcher.sh
```

The script:
- Loads `scripts-java/.env`
- Builds the JAR automatically if it does not exist
- Starts `TaskDispatcher` with all config from `.env`

On first start the dispatcher will:
1. Create the `jobQueue` collection and a `{ status: 1 }` index
2. Seed an initial batch of `PENDING` jobs (controlled by `SEED_BATCH`)
3. Start the configured number of agent threads (`INITIAL_AGENTS`)
4. Begin producing new jobs on a background thread (`PRODUCE_INTERVAL_MS`)
5. Print a live summary table every `REPORT_INTERVAL_SECS` seconds
6. Listen for HTTP control commands on `HTTP_PORT`

To force a rebuild before starting:

```bash
scripts-java/run-dispatcher.sh --rebuild
```

---

## Configuration

All settings live in `scripts-java/.env`. Defaults are shown below.

| Variable | Default | Description |
|---|---|---|
| `MONGODB_URI` | **required** | MongoDB connection string |
| `MONGO_DB` | `verify-demo` | Database name |
| `INITIAL_AGENTS` | `3` | Agent threads started at launch |
| `PRODUCE_INTERVAL_MS` | `2000` | How often a new job is inserted (ms) |
| `WORK_MIN_MS` | `1000` | Minimum simulated work duration (ms) |
| `WORK_MAX_MS` | `5000` | Maximum simulated work duration (ms) |
| `FAIL_RATE` | `0.1` | Fraction of jobs that are marked `FAILED` (0.0–1.0) |
| `HTTP_PORT` | `8080` | Port for the runtime control HTTP server |
| `REPORT_INTERVAL_SECS` | `10` | Console summary print interval (seconds) |
| `SEED_BATCH` | `10` | Initial `PENDING` jobs inserted on first startup |

### Example: high-throughput demo with 5 agents

```bash
INITIAL_AGENTS=5
PRODUCE_INTERVAL_MS=500
WORK_MIN_MS=500
WORK_MAX_MS=2000
FAIL_RATE=0.0
REPORT_INTERVAL_SECS=5
```

### Example: failure and recovery demo

```bash
INITIAL_AGENTS=3
FAIL_RATE=0.3
REPORT_INTERVAL_SECS=10
```

---

## Runtime Controls

The dispatcher exposes a lightweight HTTP server (default port `8080`) for
live control. No restart needed.

### Add an agent

```bash
curl -X POST http://localhost:8080/agents/add
```

Response `201`:
```json
{ "agentId": "agent-4" }
```

### Remove an agent

```bash
curl -X DELETE http://localhost:8080/agents/agent-2
```

Response `200`:
```json
{ "removed": "agent-2" }
```

Response `404` if the agent ID is not registered:
```json
{ "error": "agent not found", "agentId": "agent-2" }
```

### List live agents

```bash
curl http://localhost:8080/agents
```

Response `200`:
```json
["agent-1", "agent-3", "agent-4"]
```

### Get observability report (JSON)

```bash
curl http://localhost:8080/report
```

Response `200`:
```json
{
  "generatedAt": "12:05:33",
  "agentSummary": [
    { "agentId": "agent-1", "claimed": 14, "done": 13, "failed": 1 },
    { "agentId": "agent-3", "claimed":  9, "done":  9, "failed": 0 }
  ],
  "recentJobs": [
    { "jobId": "...", "agentId": "agent-1", "outcome": "DONE",   "time": "12:05:28" },
    { "jobId": "...", "agentId": "agent-3", "outcome": "FAILED", "time": "12:05:30" }
  ],
  "lifecycleLog": [
    { "time": "12:00:00", "agentId": "agent-1", "event": "REGISTERED" },
    { "time": "12:01:30", "agentId": "agent-2", "event": "DEREGISTERED" },
    { "time": "12:01:45", "agentId": "agent-4", "event": "REGISTERED" }
  ]
}
```

---

## Observability Console

Every `REPORT_INTERVAL_SECS` seconds the dispatcher prints a formatted
summary to the terminal. The same data is available on demand via
`GET /report`.

```
══════════════════════════════════════════════════════════════
  AGENT SUMMARY  (as of 12:05:33)
──────────────────────────────────────────────────────────────
  Agent              Claimed   Done   Failed
  agent-1                 14     13        1
  agent-2                  9      9        0
  agent-3                  7      6        1
──────────────────────────────────────────────────────────────
  RECENT JOBS (last 10)
  507f1f77bcf86cd799...  agent-1   DONE    12:05:28
  507f1f77bcf86cd800...  agent-3   FAILED  12:05:30
──────────────────────────────────────────────────────────────
  LIFECYCLE LOG
  12:00:00  agent-1   REGISTERED
  12:00:00  agent-2   REGISTERED
  12:01:30  agent-2   DEREGISTERED
  12:01:45  agent-4   REGISTERED
══════════════════════════════════════════════════════════════
```

---

## Elasticity Demo Script

The following sequence demonstrates adding and removing agents while the
system is running:

```bash
# Terminal 1 — start with 2 agents
INITIAL_AGENTS=2 scripts-java/run-dispatcher.sh

# Terminal 2 — observe and control
watch -n2 curl -s http://localhost:8080/agents   # live agent list

# Add agents one by one
curl -X POST http://localhost:8080/agents/add
curl -X POST http://localhost:8080/agents/add
curl -X POST http://localhost:8080/agents/add

# Check the report — new agents should appear in agentSummary
curl http://localhost:8080/report | python3 -m json.tool

# Remove a specific agent
curl -X DELETE http://localhost:8080/agents/agent-2

# Verify it's gone
curl http://localhost:8080/agents
```

---

## Data Model

Jobs are stored in the `jobQueue` collection in MongoDB.

| Field | Type | Description |
|---|---|---|
| `_id` | ObjectId | Auto-generated by MongoDB |
| `status` | String | `PENDING` → `PROCESSING` → `DONE` / `FAILED` |
| `createdAt` | Date | When the job was inserted |
| `claimedBy` | String | Agent ID that won the race (`null` until claimed) |
| `claimedAt` | Date | When the claim happened |
| `processedAt` | Date | When the job finished |
| `failureReason` | String | Set only on `FAILED` jobs |

### Status flow

```
PENDING  ──(CAS claim)──►  PROCESSING  ──(work done)──►  DONE
                                        └──(FAIL_RATE)──►  FAILED
```

Only one agent can transition a job from `PENDING` to `PROCESSING` because
`findOneAndUpdate` with `{ status: "PENDING" }` as the filter is atomic.
The first writer wins; all others receive `null` and move on.

---

## Project Files

| File | Purpose |
|---|---|
| [`TaskDispatcher.java`](src/main/java/com/ibm/verify/demo/TaskDispatcher.java) | Main entry point — wires all components |
| [`AgentWorker.java`](src/main/java/com/ibm/verify/demo/AgentWorker.java) | Change stream listener + CAS job claim |
| [`JobProducer.java`](src/main/java/com/ibm/verify/demo/JobProducer.java) | Background thread inserting new jobs |
| [`JobSeeder.java`](src/main/java/com/ibm/verify/demo/JobSeeder.java) | One-time index + initial batch seed |
| [`AgentRegistry.java`](src/main/java/com/ibm/verify/demo/AgentRegistry.java) | Live agent map with register/deregister |
| [`EmbeddedHttpServer.java`](src/main/java/com/ibm/verify/demo/EmbeddedHttpServer.java) | JDK HTTP server for runtime control |
| [`ObservabilityStore.java`](src/main/java/com/ibm/verify/demo/ObservabilityStore.java) | Thread-safe metrics + JSON/console report |
| [`ReporterThread.java`](src/main/java/com/ibm/verify/demo/ReporterThread.java) | Periodic console summary printer |
| [`.env.example`](.env.example) | Config template (copy to `.env`) |
| [`run-dispatcher.sh`](run-dispatcher.sh) | One-command build + run script |

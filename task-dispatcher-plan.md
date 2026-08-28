# Task Dispatcher POC — Plan

## Top-Level Overview

Build a single-JVM Java program that validates the "Kafka consumer group" pattern using MongoDB change streams. Multiple agent instances (threads) subscribe to a `jobQueue` collection. A new job is claimed by exactly one agent via an atomic `findOneAndUpdate` CAS. Instances can be added or removed at runtime via a lightweight embedded HTTP server. A background producer continuously inserts jobs. A reporter thread periodically prints a formatted observability summary to the console.

**Validation goals:**
1. One job is processed by exactly one agent (no duplicates).
2. Agents can be added/removed dynamically without configuration changes.
3. Full observability: which agent claimed which job, per-agent totals, and a lifecycle event log.

**Approach:** Single program, all threads in one JVM, no containers needed for the POC.

---

## Data Model

**Collection:** `jobQueue`

| Field | Type | Description |
|---|---|---|
| `_id` | ObjectId | MongoDB default |
| `status` | String | `PENDING` → `PROCESSING` → `DONE` / `FAILED` |
| `createdAt` | Date | Insertion timestamp |
| `claimedBy` | String | Agent ID that won the CAS race (null until claimed) |
| `claimedAt` | Date | When claim happened |
| `processedAt` | Date | When work finished |
| `failureReason` | String | Set only on `FAILED` |

---

## Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `MONGODB_URI` | required | MongoDB connection string |
| `MONGO_DB` | `verify-demo` | Database name |
| `INITIAL_AGENTS` | `3` | Agent threads to start at launch |
| `PRODUCE_INTERVAL_MS` | `2000` | How often producer inserts a new job |
| `WORK_MIN_MS` | `1000` | Min simulated work duration |
| `WORK_MAX_MS` | `5000` | Max simulated work duration |
| `FAIL_RATE` | `0.1` | Probability a job is marked FAILED (0.0–1.0) |
| `HTTP_PORT` | `8080` | Port for the control HTTP server |
| `REPORT_INTERVAL_SECS` | `10` | How often the summary reporter prints |

---

## Architecture

```
TaskDispatcher (main)
├── EmbeddedHttpServer          POST /agents/add, DELETE /agents/{id}, GET /agents, GET /report
├── JobProducer (thread)        inserts PENDING jobs every PRODUCE_INTERVAL_MS
├── ReporterThread (thread)     prints summary table every REPORT_INTERVAL_SECS
└── AgentRegistry
    ├── AgentWorker-1 (thread)  change stream → CAS claim → simulate work
    ├── AgentWorker-2 (thread)  change stream → CAS claim → simulate work
    └── AgentWorker-N (thread)  change stream → CAS claim → simulate work
```

---

## Sub-Tasks

---

### Sub-Task 1 — JobSeeder utility

**Status:** `[x] done`

**Intent:**  
Bootstrap the `jobQueue` collection with the correct index so the CAS claim is fast. Optionally insert an initial batch of PENDING jobs so agents have work before the producer kicks in. Mirrors the pattern in `Seed.java`.

**Expected Outcomes:**
- `jobQueue` collection exists with an index on `status`.
- An optional initial batch of N `PENDING` documents is inserted.
- Can be run standalone via a `--seed` flag or is invoked automatically by `TaskDispatcher` on startup if the collection is empty.

**Todo List:**
1. Create `JobSeeder.java` in `com.ibm.verify.demo`.
2. On `run()`: create/ensure the `jobQueue` collection and create an index on `{ status: 1 }`.
3. Accept a `batchSize` parameter (default 10); insert `batchSize` documents with `status=PENDING`, `createdAt=now`.
4. Log how many documents were inserted using ANSI green, matching the existing style in `Seed.java`.

**Relevant Context:**
- [`Seed.java`](scripts-java/src/main/java/com/ibm/verify/demo/Seed.java) — index creation and bulk insert patterns to follow.
- Collection name constant: `"jobQueue"`.

---

### Sub-Task 2 — AgentWorker

**Status:** `[x] done`

**Intent:**  
Each `AgentWorker` is a thread that independently opens its own MongoDB change stream on `jobQueue`, listens for `insert` events on `PENDING` documents, and races to claim jobs via an atomic CAS update. Only the winner processes the job; all others silently move on. The worker can be stopped cleanly by calling `shutdown()`.

**Expected Outcomes:**
- Each worker has a unique string ID (e.g. `agent-1`, `agent-2`).
- On a change stream insert event, the worker calls `findOneAndUpdate` with filter `{ _id: <id>, status: "PENDING" }` and update `{ $set: { status: "PROCESSING", claimedBy: <agentId>, claimedAt: now } }`.
- If the result is `null` (another agent won), the worker logs nothing and continues.
- If the result is non-null (this agent won), it sleeps for a random duration between `WORK_MIN_MS` and `WORK_MAX_MS`, then sets `status=DONE` (or `FAILED` based on `FAIL_RATE`).
- On shutdown, the change stream cursor is closed and the thread exits cleanly.
- All job outcomes are posted to a shared `ObservabilityStore` (defined in Sub-Task 4).

**Todo List:**
1. Create `AgentWorker.java` implementing `Runnable`.
2. Constructor takes `agentId` (String), `MongoCollection<Document> jobQueue`, `ObservabilityStore store`.
3. On `run()`: open a change stream filtered to `operationType = insert` on `jobQueue`; loop over events.
4. For each event: extract `_id`, attempt CAS claim via `findOneAndUpdate`.
5. On claim success: log `[agentId] claimed job <id>` (CYAN), sleep random duration, update `status=DONE/FAILED`, log outcome (GREEN/RED).
6. Implement `shutdown()`: set a volatile `running = false` flag and close the change stream cursor.
7. Record every claim and outcome in `ObservabilityStore`.

**Relevant Context:**
- [`WatchWaves.java`](scripts-java/src/main/java/com/ibm/verify/demo/WatchWaves.java) — change stream open pattern, `fullDocument(UPDATE_LOOKUP)`, thread-pool dispatch, ANSI colors.
- CAS pattern: `collection.findOneAndUpdate(filter, update, options)` returns `null` if no document matched.
- Use `FullDocument.UPDATE_LOOKUP` equivalent: for inserts, the full document is already in `getFullDocument()`.

---

### Sub-Task 3 — JobProducer

**Status:** `[x] done`

**Intent:**  
A background daemon thread that continuously inserts new `PENDING` jobs into `jobQueue` at a configurable rate. This provides the agents with a steady stream of work for long-running elasticity demos.

**Expected Outcomes:**
- Inserts one new `{ status: "PENDING", createdAt: now }` document every `PRODUCE_INTERVAL_MS` milliseconds.
- Logs each insertion in DIM style: `[producer] inserted job <id>`.
- Can be stopped cleanly via `shutdown()`.

**Todo List:**
1. Create `JobProducer.java` implementing `Runnable`.
2. Constructor takes `MongoCollection<Document> jobQueue`.
3. On `run()`: loop — insert one PENDING document, log it, sleep `PRODUCE_INTERVAL_MS`.
4. Implement `shutdown()`: set `running = false`; thread exits on next loop iteration.

**Relevant Context:**
- `PRODUCE_INTERVAL_MS` env var (default `2000`).
- Follow the logging style from `WatchWaves.java` `ts()` helper.

---

### Sub-Task 4 — ObservabilityStore + ReporterThread

**Status:** `[x] done`

**Intent:**  
Thread-safe in-memory store that collects three categories of observability data and a background reporter that periodically prints formatted tables to the console.

**Observability categories:**
1. **Per-job audit:** which agent processed each job and its outcome.
2. **Per-agent totals:** jobs claimed, DONE, FAILED per agent.
3. **Agent lifecycle events:** timestamp + event type (REGISTERED / DEREGISTERED) per agent ID.

**Expected Outcomes:**
- `ObservabilityStore` exposes three methods: `recordJobOutcome(agentId, jobId, outcome)`, `recordLifecycle(agentId, event)`, `printReport()`.
- `ReporterThread` calls `printReport()` every `REPORT_INTERVAL_SECS` seconds.
- `printReport()` outputs three sections:

```
══════════════════════════════════════════════
  AGENT SUMMARY  (as of HH:mm:ss)
──────────────────────────────────────────────
  Agent        Claimed   Done   Failed
  agent-1          12     11        1
  agent-2           9      9        0
  agent-3           7      6        1
──────────────────────────────────────────────
  RECENT JOBS (last 10)
  job-id          agent-1   DONE    12:01:03
  job-id          agent-2   FAILED  12:01:05
──────────────────────────────────────────────
  LIFECYCLE LOG
  12:00:00  agent-1   REGISTERED
  12:00:05  agent-2   REGISTERED
  12:01:30  agent-2   DEREGISTERED
  12:01:45  agent-4   REGISTERED
══════════════════════════════════════════════
```

**Todo List:**
1. Create `ObservabilityStore.java` with three `ConcurrentHashMap`/`CopyOnWriteArrayList` data structures.
2. Implement `recordJobOutcome(agentId, jobId, outcome)` — updates per-agent counters atomically.
3. Implement `recordLifecycle(agentId, event)` — appends a timestamped entry.
4. Implement `printReport()` — formats and prints the three-section table using ANSI colors.
5. Implement `buildReportJson()` — returns the same data as a hand-built JSON string (no external library). Structure: `{ "generatedAt": "...", "agentSummary": [...], "recentJobs": [...], "lifecycleLog": [...] }`.
6. Create `ReporterThread.java` implementing `Runnable`; sleeps `REPORT_INTERVAL_SECS * 1000` between calls to `store.printReport()`.
7. Implement `shutdown()` on `ReporterThread`.

**Relevant Context:**
- Use `AtomicInteger` or `ConcurrentHashMap` for per-agent counters (multiple `AgentWorker` threads write concurrently).
- Follow ANSI color constants from `WatchWaves.java` (BOLD, GREEN, RED, CYAN, DIM, DBAR, BAR).

---

### Sub-Task 5 — AgentRegistry + EmbeddedHttpServer

**Status:** `[x] done`

**Intent:**  
The `AgentRegistry` manages the live set of `AgentWorker` threads keyed by agent ID. The `EmbeddedHttpServer` (JDK `com.sun.net.httpserver.HttpServer`) exposes two REST endpoints to add and remove agents at runtime.

**Expected Outcomes:**
- `POST /agents/add` — creates a new `AgentWorker` with an auto-incremented ID, starts its thread, registers it, logs `REGISTERED` to `ObservabilityStore`. Returns `201` with `{ "agentId": "agent-N" }`.
- `DELETE /agents/{id}` — calls `shutdown()` on the named worker, removes it from the registry, logs `DEREGISTERED`. Returns `200` or `404` if not found.
- `GET /agents` — returns a JSON list of currently live agent IDs (for quick verification).
- `GET /report` — calls `ObservabilityStore.buildReportJson()` and returns the full report as a JSON object (same data as the console report but machine-readable). Returns `200` with `Content-Type: application/json`.
- Console log on each event in YELLOW: `[registry] agent-N REGISTERED` / `[registry] agent-N DEREGISTERED`.

**Todo List:**
1. Create `AgentRegistry.java` with a `ConcurrentHashMap<String, AgentWorker>` and an `AtomicInteger` counter.
2. Implement `register(AgentWorker)`: put in map, start thread, record lifecycle event.
3. Implement `deregister(agentId)`: look up, call `shutdown()`, remove from map, record lifecycle event.
4. Implement `liveAgentIds()`: return a snapshot list of current keys.
5. Create `EmbeddedHttpServer.java` using `com.sun.net.httpserver.HttpServer`.
6. Wire `POST /agents/add` → `AgentRegistry.register(new AgentWorker(...))`.
7. Wire `DELETE /agents/{id}` → `AgentRegistry.deregister(id)`.
8. Wire `GET /agents` → serialize `liveAgentIds()` as a JSON array string (no external library needed, manual string build).
9. Wire `GET /report` → call `ObservabilityStore.buildReportJson()` and return the result as `application/json`.
10. Start the server on `HTTP_PORT` (default `8080`).

**Relevant Context:**
- `com.sun.net.httpserver.HttpServer` is available in JDK 17 with no extra dependency.
- JSON serialization is manual (no Gson/Jackson in `pom.xml`) — build the JSON string directly in `buildReportJson()` from the same data structures used by `printReport()`.
- `AgentWorker` constructor needs a reference to `ObservabilityStore` (pass through from `TaskDispatcher`).

---

### Sub-Task 6 — TaskDispatcher (main entry point)

**Status:** `[x] done`

**Intent:**  
Wire all components together into a single runnable `main()`. This is the program the user launches. It starts the seeder, producer, reporter, initial agents, and HTTP server, then blocks until `Ctrl+C`, at which point it shuts everything down cleanly.

**Expected Outcomes:**
- Running `java -cp ... com.ibm.verify.demo.TaskDispatcher` starts the full system.
- On startup: seed if collection is empty, start `JobProducer`, start `ReporterThread`, register `INITIAL_AGENTS` workers, start HTTP server.
- On `Ctrl+C` (JVM shutdown hook): stop HTTP server, stop producer, stop reporter, shutdown all agents gracefully.
- Startup banner printed to console showing all config values and the curl commands to add/remove agents.

**Todo List:**
1. Create `TaskDispatcher.java` with a `main()` method.
2. Build `MongoClient` from `MONGODB_URI`; get the `jobQueue` collection.
3. Call `JobSeeder.run()` if `jobQueue` is empty.
4. Instantiate `ObservabilityStore`, `AgentRegistry`, `JobProducer`, `ReporterThread`, `EmbeddedHttpServer`.
5. Register `INITIAL_AGENTS` `AgentWorker` instances via `AgentRegistry`.
6. Start `JobProducer` and `ReporterThread` as daemon threads.
7. Start `EmbeddedHttpServer`.
8. Print startup banner with config summary and curl examples.
9. Register a JVM shutdown hook that calls `shutdown()` on all components in reverse order.
10. Block main thread with `Thread.currentThread().join()` (or a `CountDownLatch`) so the program stays alive.

**Relevant Context:**
- `MONGODB_URI` env var is required; fail fast with a clear message if absent (see `WatchWaves.java` pattern).
- Daemon threads for producer and reporter mean they auto-stop when JVM exits, but explicit `shutdown()` gives cleaner log output.
- Do **not** change `pom.xml` main class (it points to `WatchWaves`) — `TaskDispatcher` is run directly with `-cp` or via a separate run alias.

---

### Sub-Task 7 — Run instructions

**Status:** `[x] done`

**Intent:**
Document how to compile and run `TaskDispatcher` without modifying `pom.xml`. The existing default `mvn package` and `WatchWaves` entry point remain completely untouched. A `README` section (or header comment in `TaskDispatcher.java`) explains the `java -cp` command.

**Expected Outcomes:**
- `pom.xml` is **not changed**.
- `TaskDispatcher.java` has a top-of-file comment block showing the exact compile and run commands, matching the style used in `WatchWaves.java`.
- The comment shows:
  1. `mvn package` — builds the shaded JAR (unchanged).
  2. `java -cp target/verify-demo.jar com.ibm.verify.demo.TaskDispatcher` — launches the dispatcher.
  3. Example curl commands for `POST /agents/add`, `DELETE /agents/{id}`, `GET /agents`, `GET /report`.
  4. All relevant env vars with their defaults.

**Todo List:**
1. Add a multi-line comment block at the top of `TaskDispatcher.java` (after the package declaration) documenting the compile + run commands and all env vars.
2. No changes to `pom.xml`.

**Relevant Context:**
- [`WatchWaves.java`](scripts-java/src/main/java/com/ibm/verify/demo/WatchWaves.java) lines 1–16 — existing comment style to follow exactly.

---

## Implementation Order

Sub-tasks are designed to be implemented in this sequence (each builds on the previous):

```
1 JobSeeder  →  2 AgentWorker  →  3 JobProducer
                                        ↓
                         4 ObservabilityStore + ReporterThread
                                        ↓
                         5 AgentRegistry + EmbeddedHttpServer
                                        ↓
                              6 TaskDispatcher (main)
                                        ↓
                              7 pom.xml update
```

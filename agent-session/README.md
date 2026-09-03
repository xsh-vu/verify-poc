# agent-session

A standalone, drop-in library for **agent liveness and crash detection on MongoDB** —
the equivalent of ZooKeeper's session-bound ephemeral nodes. Its only dependency is
the MongoDB sync driver your application already uses.

Use it unchanged in the POC and in production: agents call one line to register a
heartbeat; a single monitor detects losses and invokes your recovery action.

## What you integrate

**Agent side — one line** (register on start, auto-renew, clean removal on close):

```java
try (AgentSession session = AgentSession.join(db, agentId, "ENVOPS", site)) {
    // run the agent; heartbeat is registered + renewed on its own thread,
    // and the session is removed cleanly when this block exits.
}
```

That is the entire agent footprint. No change to your job loop, change streams, or
data model. The heartbeat runs on its own thread, so a long job never looks like a
crash.

**Detection side — run once, anywhere** (zero code in the agents):

```java
SessionMonitor monitor = new SessionMonitor(sessions, ev -> {
    // >>> your recovery action <<<
    if (ev.allInstancesDown()) {
        // e.g. fail this agentType's work over to another site/region
    }
});
new Thread(monitor).start();
```

Or just run the bundled app: `com.ibm.verify.session.SessionMonitorApp`.

**One-time setup** (TTL cleanup index, type-lookup index, change-stream pre-images):

```java
AgentSession.ensureIndexes(db);   // default "agentSessions" collection
```

## How it works

Most of the mechanism lives in MongoDB, so the application maintains almost none of it:

- Each session is a document in `agentSessions` (`_id` = unique session id, plus
  `agentId`, `agentType`, `site`, `payload`, `lastHeartbeat`, `expiresAt`).
- **Timestamps are server-side.** `start()` and each renewal are pipeline updates that
  set `lastHeartbeat = $$NOW` and `expiresAt = $$NOW + SESSION_TTL_MS`. No client clock
  is involved, so the lease is immune to per-host clock drift.
- **Cleanup is MongoDB's job.** A TTL index on `expiresAt` removes a session the moment
  it lapses — this *is* the ephemeral-node cleanup; nothing in your code deletes sessions.
- **Detection is push-based.** `SessionMonitor` watches a change stream for `delete`
  events. Using the delete pre-image it distinguishes a crash (doc still `ALIVE` when the
  TTL reaps it → fires your listener) from a graceful exit (marked `LEFT` first → ignored).
- **Graceful vs. crash**: `close()` marks the session `LEFT` and deletes it immediately
  (no alert); a crash simply stops renewals, the doc lapses, and the TTL reaps it.

> **Detection latency** is bounded by MongoDB's TTL monitor, which runs about once a
> minute — so "offline" can lag up to ~`SESSION_TTL_MS` + 60s. That's the trade-off for
> pushing cleanup onto MongoDB; if you need sub-second failover, keep a lease-sweep
> monitor instead.

## Requirements

- A replica set / Atlas (change streams).
- **MongoDB 6.0+** with change-stream pre-images — `ensureIndexes(...)` enables them via
  `collMod`.

## Configuration (env vars, all optional)

| Var | Default | Meaning |
|---|---|---|
| `HEARTBEAT_INTERVAL_MS` | `3000` | how often each agent renews |
| `SESSION_TTL_MS` | `30000` | session timeout — written to `expiresAt`, reaped by the TTL index |

Both are also settable per-instance via `SessionHeartbeat` constructor args, so nothing
forces env-based config in production.

## API surface

| Type | Purpose |
|---|---|
| `AgentSession` | one-line facade (`AutoCloseable`) + `ensureIndexes(...)` |
| `SessionHeartbeat` | lower-level register/renew/deregister if you need it |
| `SessionMonitor` | the change-stream detector (`Runnable`; run one instance) |
| `SessionListener` | your recovery hook; `ExpiredSession` carries the context |
| `SessionMonitorApp` | ready-to-run standalone monitor (copy as a template) |

## Build

```sh
mvn -q -pl agent-session -am install     # from the repo root, installs the library
# or build everything: mvn -q package    # from the repo root
```

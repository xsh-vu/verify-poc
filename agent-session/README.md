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

**One-time setup** (indexes — TTL backstop + monitor lookups):

```java
AgentSession.ensureIndexes(db.getCollection("agentSessions"));
```

## How it works

- Each session is a document in `agentSessions` (`_id` = unique session id, plus
  `agentId`, `agentType`, `site`, `payload`, `lastHeartbeat`, `expiresAt`).
- **Detection** = heartbeat + lease + monitor. The monitor declares an instance
  offline once `lastHeartbeat` is older than `LEASE_MS`, fires your listener, and
  deletes the doc. Latency ≈ `LEASE_MS + MONITOR_INTERVAL_MS`.
- **Cleanup / bounded growth** = a TTL index on `expiresAt`. `LEASE_MS` is kept
  shorter than `SESSION_TTL_MS`, so the monitor always reacts before the TTL reaps
  the doc; the TTL is only the backstop if the monitor itself is down.
- **Graceful vs. crash**: `close()` deletes the session immediately (no alert);
  a crash simply stops renewals and is caught by the lease.

## Configuration (env vars, all optional)

| Var | Default | Meaning |
|---|---|---|
| `HEARTBEAT_INTERVAL_MS` | `3000` | how often each agent renews |
| `SESSION_TTL_MS` | `30000` | TTL backstop lease written to `expiresAt` |
| `LEASE_MS` | `9000` | missed-heartbeat threshold for "offline" |
| `MONITOR_INTERVAL_MS` | `2000` | how often the monitor sweeps |

All are also settable per-instance via constructor args (`SessionHeartbeat`,
`SessionMonitor`) so nothing forces env-based config in production.

## API surface

| Type | Purpose |
|---|---|
| `AgentSession` | one-line facade (`AutoCloseable`) + `ensureIndexes(...)` |
| `SessionHeartbeat` | lower-level register/renew/deregister if you need it |
| `SessionMonitor` | the detector (`Runnable`, or call `sweep()` from your scheduler) |
| `SessionListener` | your recovery hook; `ExpiredSession` carries the context |
| `SessionMonitorApp` | ready-to-run standalone monitor (copy as a template) |

## Build

```sh
mvn -q -pl agent-session -am install     # from the repo root, installs the library
# or build everything: mvn -q package    # from the repo root
```

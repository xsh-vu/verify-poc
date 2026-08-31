# Agent Session Heartbeat & Crash Detection

## What this adds and why

The task dispatcher can now **detect when an agent instance goes offline** — whether it shut down cleanly or crashed/lost its connection — and **automatically invoke a recovery action you define.** This is the MongoDB equivalent of a ZooKeeper ephemeral registration: in ZooKeeper an instance registers a session-bound node that disappears when the session dies; here each instance keeps a heartbeat, and when the heartbeat stops, the platform detects it and fires your handler.

| ZooKeeper concept | Our MongoDB implementation |
|---|---|
| Ephemeral node under a session | A document in `agentSessions` (unique `_id` + payload) |
| Node auto-removed on session loss | Heartbeat lapses → detected by monitor → deleted; TTL index as backstop |
| Session-expiry / NodeDeleted callback | `SessionListener.onSessionExpired(...)` — your recovery hook |
| "All instances of a role gone" | `allInstancesDown()` on the event |

## New data model — `agentSessions`

One document per live instance:

```js
{
  _id:           "<uuid>",           // unique session id (the "node name")
  agentId:       "agent-3",          // logical worker id
  agentType:     "ENVOPS",           // role — drives the "all instances down" check
  site:          "site-a",           // region — the failover source
  payload:       { host, pid, startedAt },
  status:        "ALIVE",            // ALIVE | DOWN
  lastHeartbeat: ISODate,            // refreshed every HEARTBEAT_INTERVAL_MS
  expiresAt:     ISODate             // TTL target = lastHeartbeat + SESSION_TTL_MS
}
```

Indexes created automatically at startup: TTL on `expiresAt`, plus `{agentType, status}` and `{lastHeartbeat}` to support detection.

## How it works — the session lifecycle

1. **Register** — when an agent starts, it inserts its session doc.
2. **Renew** — a dedicated heartbeat thread updates `lastHeartbeat`/`expiresAt` every `HEARTBEAT_INTERVAL_MS`. This runs on its **own thread**, so a long-running job never delays the heartbeat and makes a healthy agent look dead.
3. **Graceful stop** — the agent deletes its own session doc (clean, expected).
4. **Crash** — the agent stops renewing. `SessionMonitor` sweeps every `MONITOR_INTERVAL_MS`, finds any `ALIVE` session with no heartbeat for longer than `LEASE_MS`, marks it `DOWN`, **calls your listener**, and removes the doc.

## The key design decision: lease vs. TTL (two layers)

There are two independent timeouts, and this separation matters:

- **`LEASE_MS` (default 9s)** — the *application-level* threshold the monitor uses to declare an instance offline. This is your **detection** signal, with deterministic latency (≈ `LEASE_MS + MONITOR_INTERVAL_MS`).
- **`SESSION_TTL_MS` (default 30s)** — the value written to `expiresAt` for the TTL index. This is a **safety net** that bounds the collection's size if the monitor itself is not running.

`LEASE_MS` is deliberately **shorter** than `SESSION_TTL_MS` so the monitor always detects and reacts *before* the TTL index deletes the document. This directly addresses the concern raised in the sync — **MongoDB doesn't auto-remove stale nodes like ZooKeeper ephemerals, so the collection could grow unbounded.** The TTL index provides that automatic cleanup as a backstop; the monitor handles fast, reliable detection.

> Note: MongoDB's TTL background task runs roughly once a minute, so TTL alone is too coarse for detection — that's why it's the backstop, not the primary signal.

## Integration surface — what your application actually changes

This ships as a standalone **`agent-session`** module (MongoDB-driver-only dependency),
usable unchanged in the POC and in production.

**Agent side — one line** (register on start, auto-renew, clean removal on close):

```java
try (AgentSession session = AgentSession.join(db, agentId, "ENVOPS", site)) {
    // run the agent; heartbeat registered + renewed automatically,
    // session removed cleanly when this block exits.
}
```

No changes to your job loop, change streams, or data model. **Detection needs zero
code in the agents** — run `SessionMonitor` (or the bundled `SessionMonitorApp`) once,
anywhere, pointed at the same database. One-time index setup:
`AgentSession.ensureIndexes(db.getCollection("agentSessions"))`.

## Plugging in your recovery action

Detection is handled for you; you supply the reaction by implementing `SessionListener`. In the POC it's a lambda in `TaskDispatcher` with a marked insertion point:

```java
SessionListener onOffline = ev -> {
    // (framework already logged it and recorded the event)
    if (ev.allInstancesDown()) {
        // >>> YOUR FOLLOW-UP ACTION HERE <<<
        // e.g. move this agentType's tasks to another site/region,
        //      page on-call, or update routing config.
    }
};
```

The event gives you everything to decide: `agentId`, `agentType`, `site`, `lastHeartbeat`, `millisSinceHeartbeat`, and `remainingAliveOfType`. The included commented example shows the "fail work over to another site when all instances of a role are down" scenario. Your handler runs isolated — if it throws, detection of other lost sessions continues.

## Operating & demoing it — HTTP endpoints

| Endpoint | Purpose |
|---|---|
| `GET /sessions` | List live sessions with current heartbeat age (ms) |
| `POST /agents/{id}/kill` | **Simulate a crash** — stops the heartbeat with no cleanup, so you can watch detection fire |
| `DELETE /agents/{id}` | Graceful stop — removes the session cleanly (no alert) |
| `POST /agents/add`, `GET /agents`, `GET /report` | (existing) |

Demo: start the dispatcher, `curl localhost:8080/sessions`, then `curl -X POST localhost:8080/agents/agent-2/kill` and watch the monitor log `session EXPIRED` and invoke the handler ~`LEASE_MS` later.

## Configuration (environment variables)

| Var | Default | Meaning |
|---|---|---|
| `AGENT_TYPE` | `ENVOPS` | Role stamped on sessions |
| `SITE` | `site-a` | This dispatcher's region |
| `HEARTBEAT_INTERVAL_MS` | `3000` | How often each agent renews |
| `SESSION_TTL_MS` | `30000` | TTL backstop lease |
| `LEASE_MS` | `9000` | Missed-heartbeat threshold for "offline" |
| `MONITOR_INTERVAL_MS` | `2000` | How often the monitor sweeps |

Rule of thumb: keep `LEASE_MS` a small multiple of `HEARTBEAT_INTERVAL_MS` (tolerate ~2–3 missed beats), and keep it comfortably below `SESSION_TTL_MS`.

## Where the code lives

- **`agent-session/` module** (reusable library, driver-only dependency):
  `AgentSession` (facade + `ensureIndexes`), `SessionHeartbeat`, `SessionMonitor`,
  `SessionListener`, `SessionMonitorApp` (standalone monitor). See `agent-session/README.md`.
- **POC wiring in `scripts-java`** (consumes the module): `AgentWorker` (register/renew/
  graceful-delete + crash sim), `AgentRegistry` (kill + wiring), `JobSeeder`
  (`AgentSession.ensureIndexes`), `TaskDispatcher` (monitor wiring + your hook + config),
  `EmbeddedHttpServer` (`/sessions`, `/kill`).

Build both from the repo root: `mvn -q package`.

## Known limitations / suggested follow-ups

1. **`kill` doesn't interrupt in-flight work** — a simulated crash mid-job lets that job finish rather than stranding it in `PROCESSING`. Session detection is unaffected. A faithful in-flight-crash test needs the change-stream cursor-close fix.
2. **Orphaned `PROCESSING` jobs** — a crashed agent's claimed job isn't yet auto-reclaimed; that reassignment is the natural content of your follow-up handler (or a small addition to it).
3. **HTTP control plane has no auth and binds all interfaces** — fine for a localhost demo; lock down before any shared environment.

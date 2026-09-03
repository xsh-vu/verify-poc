# Agent Session Heartbeat & Crash Detection

## What this adds and why

The task dispatcher can now **detect when an agent instance goes offline** — whether it shut down cleanly or crashed/lost its connection — and **automatically invoke a recovery action you define.** This is the MongoDB equivalent of a ZooKeeper ephemeral registration: in ZooKeeper an instance registers a session-bound node that disappears when the session dies; here each instance keeps a heartbeat, and when the heartbeat stops, the platform detects it and fires your handler.

| ZooKeeper concept | Our MongoDB implementation |
|---|---|
| Ephemeral node under a session | A document in `agentSessions` (unique `_id` + payload) |
| Node auto-removed on session loss | Heartbeat lapses → **TTL index** reaps the doc server-side |
| Session-expiry / NodeDeleted callback | Change stream on the delete → `SessionListener.onSessionExpired(...)`, your recovery hook |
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

Set up automatically at startup: a **TTL index** on `expiresAt` (the authoritative cleanup), a `{agentType, status}` index for the "any live instance of this type?" lookup, and **change-stream pre-images** enabled on the collection (so the monitor can read a deleted session's fields). Requires MongoDB 6.0+.

## How it works — the session lifecycle

1. **Register** — when an agent starts, it upserts its session doc. Timestamps are
   computed **server-side** (`lastHeartbeat = $$NOW`, `expiresAt = $$NOW + SESSION_TTL_MS`),
   so no client clock is involved.
2. **Renew** — a dedicated heartbeat thread reissues that server-side update every `HEARTBEAT_INTERVAL_MS`, pushing `expiresAt` forward. It runs on its **own thread**, so a long-running job never delays the heartbeat and makes a healthy agent look dead.
3. **Graceful stop** — the agent marks its session `LEFT` and deletes it (clean, expected — no alert).
4. **Crash** — the agent stops renewing. `expiresAt` lapses, the **TTL index reaps the doc** server-side, and `SessionMonitor`'s change stream turns that delete into a **call to your listener**.

## The key design decision: push it onto MongoDB

The whole mechanism is offloaded to MongoDB so the application maintains almost none of it:

- **Timestamps** — server-side via `$$NOW`, immune to per-host clock drift.
- **Cleanup** — a single TTL index on `expiresAt` removes a lapsed session automatically. This *is* the ephemeral-node cleanup; nothing in your code deletes sessions. It directly answers the concern raised in the sync — **MongoDB doesn't auto-remove stale nodes like ZooKeeper ephemerals** — by making the TTL index the authoritative reaper.
- **Detection** — `SessionMonitor` watches a change stream for `delete` events and uses the delete **pre-image** to tell a crash (doc still `ALIVE` when the TTL reaps it → fire the listener) from a graceful exit (marked `LEFT` first → ignored). No polling, no sweep.

There is now a **single timeout** — `SESSION_TTL_MS`, the session's time-to-live — rather than a separate lease.

> **Trade-off — detection latency.** MongoDB's TTL background task runs roughly once a minute, so "offline" can lag up to ~`SESSION_TTL_MS` + 60s. That is the cost of pushing cleanup onto MongoDB. If you need sub-second failover like ZooKeeper, run a lease-sweep monitor instead of (or alongside) the TTL.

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
anywhere, pointed at the same database. One-time setup (TTL cleanup index, type-lookup
index, change-stream pre-images): `AgentSession.ensureIndexes(db)`.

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

Demo: start the dispatcher, `curl localhost:8080/sessions`, then `curl -X POST localhost:8080/agents/agent-2/kill` and watch the recovery handler fire once the session lapses and the TTL index reaps it (see the latency note above).

## Configuration (environment variables)

| Var | Default | Meaning |
|---|---|---|
| `AGENT_TYPE` | `ENVOPS` | Role stamped on sessions |
| `SITE` | `site-a` | This dispatcher's region |
| `HEARTBEAT_INTERVAL_MS` | `3000` | How often each agent renews |
| `SESSION_TTL_MS` | `30000` | Session timeout — written to `expiresAt`, reaped by the TTL index |

Rule of thumb: keep `SESSION_TTL_MS` a small multiple of `HEARTBEAT_INTERVAL_MS` (tolerate ~2–3 missed beats). Detection fires once the TTL index reaps the lapsed doc (~once a minute).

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

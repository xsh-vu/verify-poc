package com.ibm.verify.session;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import org.bson.Document;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * SessionHeartbeat — one agent instance's liveness session, the MongoDB equivalent
 * of a ZooKeeper ephemeral registration.
 *
 *   start()          register the session (unique _id + payload) and begin renewals.
 *                    All timestamps are computed server-side with {@code $$NOW}, so
 *                    leases stay correct even when agent hosts' clocks drift.
 *   renew()          runs on its OWN scheduler, so a long-running job never stalls the
 *                    heartbeat and makes a healthy instance look dead. Each renewal
 *                    pushes expiresAt forward via {@code $$NOW}; if renewals stop, the
 *                    TTL index reaps the doc — no application code deletes anything.
 *   deregister()     graceful removal: mark the session LEFT, then delete it. The LEFT
 *                    marker lets the change-stream detector tell a clean exit apart from
 *                    a crash (whose doc stays ALIVE until the TTL index removes it).
 *   simulateCrash()  stop renewing but LEAVE the doc ALIVE to lapse (for tests/demos).
 *
 * Most callers should use {@link AgentSession} rather than this class directly.
 * This library never prints; observability is the application's concern.
 */
public class SessionHeartbeat {

    // Defaults (overridable per-instance via the 6-arg constructor). Kept as env-var
    // reads so the same jar is drop-in for the POC without any wiring.
    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = envLong("HEARTBEAT_INTERVAL_MS",  3_000);
    public static final long DEFAULT_SESSION_TTL_MS        = envLong("SESSION_TTL_MS",        30_000);

    static long envLong(String k, long def) {
        String v = System.getenv(k);
        return v != null ? Long.parseLong(v) : def;
    }

    private final MongoCollection<Document> sessions;
    private final String sessionId;
    private final String agentId;
    private final String agentType;
    private final String site;
    private final long   heartbeatIntervalMs;
    private final long   sessionTtlMs;
    private final ScheduledExecutorService scheduler;

    public SessionHeartbeat(MongoCollection<Document> sessions,
                            String agentId, String agentType, String site) {
        this(sessions, agentId, agentType, site,
             DEFAULT_HEARTBEAT_INTERVAL_MS, DEFAULT_SESSION_TTL_MS);
    }

    public SessionHeartbeat(MongoCollection<Document> sessions,
                            String agentId, String agentType, String site,
                            long heartbeatIntervalMs, long sessionTtlMs) {
        this.sessions            = sessions;
        this.agentId             = agentId;
        this.agentType           = agentType;
        this.site                = site;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.sessionTtlMs        = sessionTtlMs;
        this.sessionId           = UUID.randomUUID().toString();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, agentId + "-heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    public String sessionId() { return sessionId; }

    /** Register the session (unique id + payload) and start renewing on its own thread. */
    public void start() {
        String host;
        try { host = InetAddress.getLocalHost().getHostName(); }
        catch (Exception e) { host = "unknown"; }
        String pid = ManagementFactory.getRuntimeMXBean().getName();   // e.g. 12345@host

        // Register via a pipeline upsert whose time fields MongoDB computes server-side:
        // startedAt/lastHeartbeat = $$NOW, expiresAt = $$NOW + ttl. No client clock is
        // involved, so the TTL lease is immune to per-host clock skew.
        sessions.updateOne(
                Filters.eq("_id", sessionId),
                List.of(new Document("$set", new Document()
                        .append("agentId",   agentId)
                        .append("agentType", agentType)   // role — drives "all instances down"
                        .append("site",      site)        // region — failover source
                        .append("payload",   new Document("host", host)
                                                    .append("pid", pid)
                                                    .append("startedAt", "$$NOW"))
                        .append("status",        "ALIVE")
                        .append("lastHeartbeat", "$$NOW")
                        .append("expiresAt", new Document("$add",
                                List.of("$$NOW", sessionTtlMs))))),
                new UpdateOptions().upsert(true));

        scheduler.scheduleAtFixedRate(this::renew,
                heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void renew() {
        try {
            // Server-side timestamps ($$NOW): MongoDB stamps lastHeartbeat and recomputes
            // expiresAt, so the TTL index reaps this doc exactly sessionTtlMs after the
            // last successful renewal — no client clock, no drift.
            sessions.updateOne(Filters.eq("_id", sessionId),
                    List.of(new Document("$set", new Document()
                            .append("lastHeartbeat", "$$NOW")
                            .append("expiresAt", new Document("$add",
                                    List.of("$$NOW", sessionTtlMs))))));
        } catch (Exception ignored) {
            // Transient write error — the next tick renews; the lease absorbs one miss.
        }
    }

    /** Graceful shutdown — mark the session LEFT, then remove it immediately. */
    public void deregister() {
        scheduler.shutdownNow();
        try {
            // The LEFT marker is what the change-stream detector reads from the delete
            // pre-image to skip a clean exit; a crash never reaches this line, so its
            // doc stays ALIVE until the TTL index reaps it and detection fires.
            sessions.updateOne(Filters.eq("_id", sessionId), Updates.set("status", "LEFT"));
            sessions.deleteOne(Filters.eq("_id", sessionId));
        } catch (Exception ignored) {}
    }

    /** Simulate a hard crash — stop heartbeating but leave the session doc ALIVE to
     *  lapse, so the TTL index reaps it and {@link SessionMonitor} detects the loss. */
    public void simulateCrash() {
        scheduler.shutdownNow();
    }
}

package com.ibm.verify.session;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import org.bson.Document;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * SessionHeartbeat — one agent instance's liveness session, the MongoDB equivalent
 * of a ZooKeeper ephemeral registration.
 *
 *   start()          insert the session doc (unique _id + payload) and begin renewals
 *   renew()          runs on its OWN scheduler, so a long-running job never stalls the
 *                    heartbeat and makes a healthy instance look dead
 *   deregister()     graceful removal: stop renewing and delete the session doc
 *   simulateCrash()  stop renewing but LEAVE the doc to go stale (for tests/demos)
 *
 * Most callers should use {@link AgentSession} rather than this class directly.
 * This library never prints; observability is the application's concern.
 */
public class SessionHeartbeat {

    // Defaults (overridable per-instance via the 6-arg constructor). Kept as env-var
    // reads so the same jar is drop-in for the POC without any wiring.
    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = envLong("HEARTBEAT_INTERVAL_MS",  3_000);
    public static final long DEFAULT_SESSION_TTL_MS        = envLong("SESSION_TTL_MS",        30_000);

    private static long envLong(String k, long def) {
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
        long now = System.currentTimeMillis();

        String host;
        try { host = InetAddress.getLocalHost().getHostName(); }
        catch (Exception e) { host = "unknown"; }
        String pid = ManagementFactory.getRuntimeMXBean().getName();   // e.g. 12345@host

        sessions.insertOne(new Document("_id", sessionId)
                .append("agentId",       agentId)
                .append("agentType",     agentType)   // role — drives "all instances down"
                .append("site",          site)        // region — failover source
                .append("payload",       new Document("host", host)
                                                .append("pid", pid)
                                                .append("startedAt", new Date(now)))
                .append("status",        "ALIVE")
                .append("lastHeartbeat", new Date(now))
                .append("expiresAt",     new Date(now + sessionTtlMs)));

        scheduler.scheduleAtFixedRate(this::renew,
                heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void renew() {
        try {
            long now = System.currentTimeMillis();
            sessions.updateOne(Filters.eq("_id", sessionId), Updates.combine(
                    Updates.set("lastHeartbeat", new Date(now)),
                    Updates.set("expiresAt",     new Date(now + sessionTtlMs))));
        } catch (Exception ignored) {
            // Transient write error — the next tick renews; the lease absorbs one miss.
        }
    }

    /** Graceful shutdown — stop renewing and remove the session doc immediately. */
    public void deregister() {
        scheduler.shutdownNow();
        try { sessions.deleteOne(Filters.eq("_id", sessionId)); }
        catch (Exception ignored) {}
    }

    /** Simulate a hard crash — stop heartbeating but leave the session doc to go
     *  stale, so {@link SessionMonitor} (then the TTL index) detects the loss. */
    public void simulateCrash() {
        scheduler.shutdownNow();
    }
}

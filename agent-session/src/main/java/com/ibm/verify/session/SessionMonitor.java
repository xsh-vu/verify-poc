package com.ibm.verify.session;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import org.bson.Document;

import java.util.Date;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * SessionMonitor — the external observer that detects agent session expiry, the
 * MongoDB equivalent of ZooKeeper declaring a session dead once its heartbeats stop.
 *
 * Run it in exactly one place (a sidecar, a service, or {@link SessionMonitorApp}).
 * Every sweep interval it finds ALIVE sessions whose last heartbeat is older than the
 * lease (missed heartbeats = presumed offline), atomically flips each to DOWN — so the
 * hook fires exactly once even across several monitors — invokes the SessionListener,
 * then deletes the doc.
 *
 * The lease is deliberately shorter than {@link SessionHeartbeat}'s session TTL so the
 * monitor always detects a loss BEFORE the TTL index reaps the document; the TTL is
 * only the backstop that bounds collection growth if this monitor is not running.
 *
 * This library never prints on the normal path; logging is the listener's job.
 */
public class SessionMonitor implements Runnable {

    public static final long DEFAULT_LEASE_MS          = envLong("LEASE_MS",             9_000);
    public static final long DEFAULT_SWEEP_INTERVAL_MS = envLong("MONITOR_INTERVAL_MS",  2_000);

    private static long envLong(String k, long def) {
        String v = System.getenv(k);
        return v != null ? Long.parseLong(v) : def;
    }

    private final MongoCollection<Document> sessions;
    private final SessionListener listener;
    private final long leaseMs;
    private final long sweepIntervalMs;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public SessionMonitor(MongoCollection<Document> sessions, SessionListener listener) {
        this(sessions, listener, DEFAULT_LEASE_MS, DEFAULT_SWEEP_INTERVAL_MS);
    }

    public SessionMonitor(MongoCollection<Document> sessions, SessionListener listener,
                          long leaseMs, long sweepIntervalMs) {
        this.sessions        = sessions;
        this.listener        = listener;
        this.leaseMs         = leaseMs;
        this.sweepIntervalMs = sweepIntervalMs;
    }

    public long leaseMs()         { return leaseMs; }
    public long sweepIntervalMs() { return sweepIntervalMs; }

    @Override
    public void run() {
        while (running.get()) {
            try {
                Thread.sleep(sweepIntervalMs);
                if (running.get()) sweep();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("[session-monitor] sweep error: " + e.getMessage());
            }
        }
    }

    /** One detection pass. Public so callers can drive it from their own scheduler. */
    public void sweep() {
        long now = System.currentTimeMillis();
        Date deadline = new Date(now - leaseMs);

        for (Document s : sessions.find(Filters.and(
                Filters.eq("status", "ALIVE"),
                Filters.lt("lastHeartbeat", deadline)))) {

            Object id = s.get("_id");

            // Atomically claim the detection: only one sweep flips ALIVE → DOWN, so the
            // hook fires exactly once even with multiple monitor instances.
            Document won = sessions.findOneAndUpdate(
                    Filters.and(Filters.eq("_id", id), Filters.eq("status", "ALIVE")),
                    Updates.set("status", "DOWN"));
            if (won == null) continue;   // already handled elsewhere

            String agentType = s.getString("agentType");
            long remaining = sessions.countDocuments(Filters.and(
                    Filters.eq("agentType", agentType),
                    Filters.eq("status", "ALIVE")));

            Date lastHb  = s.getDate("lastHeartbeat");
            long sinceMs = now - (lastHb != null ? lastHb.getTime() : now);

            SessionListener.ExpiredSession event = new SessionListener.ExpiredSession(
                    String.valueOf(id), s.getString("agentId"), agentType,
                    s.getString("site"), lastHb, sinceMs, remaining);

            // Customer follow-up action — isolated so a throwing handler cannot stop
            // detection of the remaining dead sessions.
            try {
                listener.onSessionExpired(event);
            } catch (Exception e) {
                System.err.println("[session-monitor] listener threw for "
                        + event.agentId + ": " + e.getMessage());
            }

            // Handled — remove the doc now; the TTL index is only the backstop.
            sessions.deleteOne(Filters.eq("_id", id));
        }
    }

    public void shutdown() { running.set(false); }
}

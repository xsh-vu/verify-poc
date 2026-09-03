package com.ibm.verify.session;

import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocumentBeforeChange;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * SessionMonitor — the external observer that detects agent session expiry, the
 * MongoDB equivalent of ZooKeeper declaring a session dead once its heartbeats stop.
 *
 * Detection is push-based, not polled: it opens a change stream on the sessions
 * collection and reacts to {@code delete} events. A session doc disappears for exactly
 * one of two reasons, and the delete pre-image tells them apart:
 *   - crash / lost connection → heartbeats stopped, the doc lapsed, and the <b>TTL
 *     index</b> reaped it while it was still {@code ALIVE} → fire the listener.
 *   - graceful shutdown → the agent marked it {@code LEFT} before deleting → ignore.
 *
 * Cleanup is entirely MongoDB's job (the TTL index); this monitor only turns the
 * resulting delete into a recovery callback. Run it in exactly one place (a sidecar,
 * a service, or {@link SessionMonitorApp}); multiple instances each see every event
 * and would fire the hook more than once.
 *
 * Requires pre-images enabled on the collection — {@link AgentSession#ensureIndexes}
 * does this. This library never prints on the normal path; logging is the listener's job.
 */
public class SessionMonitor implements Runnable {

    private final MongoCollection<Document> sessions;
    private final SessionListener listener;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private volatile MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;

    public SessionMonitor(MongoCollection<Document> sessions, SessionListener listener) {
        this.sessions = sessions;
        this.listener = listener;
    }

    @Override
    public void run() {
        // Only deletes matter: a TTL reap of a crashed session, or an agent's graceful
        // self-delete. REQUIRED pre-image gives us the doc's fields as they were at delete.
        List<Bson> pipeline = List.of(Aggregates.match(Filters.eq("operationType", "delete")));
        try {
            cursor = sessions.watch(pipeline)
                    .fullDocumentBeforeChange(FullDocumentBeforeChange.REQUIRED)
                    .cursor();
            while (running.get() && cursor.hasNext()) {
                Document before = cursor.next().getFullDocumentBeforeChange();
                if (before == null) continue;                              // no pre-image
                if (!"ALIVE".equals(before.getString("status"))) continue; // graceful LEFT
                handleExpiry(before);
            }
        } catch (Exception e) {
            if (running.get())
                System.err.println("[session-monitor] change stream error: " + e.getMessage());
        }
    }

    /** Turn one lapsed session (its delete pre-image) into a recovery callback. */
    private void handleExpiry(Document before) {
        Object id        = before.get("_id");
        String agentType = before.getString("agentType");

        long remaining = sessions.countDocuments(Filters.and(
                Filters.eq("agentType", agentType),
                Filters.eq("status", "ALIVE")));

        Date lastHb  = before.getDate("lastHeartbeat");
        long sinceMs = lastHb != null ? System.currentTimeMillis() - lastHb.getTime() : -1;

        SessionListener.ExpiredSession event = new SessionListener.ExpiredSession(
                String.valueOf(id), before.getString("agentId"), agentType,
                before.getString("site"), lastHb, sinceMs, remaining);

        // Customer follow-up action — isolated so a throwing handler cannot stop
        // detection of the remaining dead sessions.
        try {
            listener.onSessionExpired(event);
        } catch (Exception e) {
            System.err.println("[session-monitor] listener threw for "
                    + event.agentId + ": " + e.getMessage());
        }
    }

    public void shutdown() {
        running.set(false);
        MongoChangeStreamCursor<?> c = cursor;
        if (c != null) {
            try { c.close(); } catch (Exception ignored) {}
        }
    }
}

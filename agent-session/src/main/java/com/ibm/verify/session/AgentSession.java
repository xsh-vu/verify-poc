package com.ibm.verify.session;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import org.bson.Document;

import java.util.concurrent.TimeUnit;

/**
 * AgentSession — one-line entry point for the agent side.
 *
 * The entire integration an agent needs:
 * <pre>{@code
 *   try (AgentSession s = AgentSession.join(db, agentId, "ENVOPS", site)) {
 *       // ... run the agent; the heartbeat is registered and renewed automatically,
 *       //     and the session is removed cleanly when this block exits.
 *   }
 * }</pre>
 *
 * Detection + recovery live in {@link SessionMonitor} / {@link SessionListener},
 * run once elsewhere — the agent never touches them.
 */
public final class AgentSession implements AutoCloseable {

    /** Default collection name; override with the collection-taking factory. */
    public static final String DEFAULT_COLLECTION = "agentSessions";

    private final SessionHeartbeat heartbeat;

    private AgentSession(SessionHeartbeat heartbeat) { this.heartbeat = heartbeat; }

    /** Register + start heartbeating, using the default {@code agentSessions} collection. */
    public static AgentSession join(MongoDatabase db, String agentId, String agentType, String site) {
        return join(db.getCollection(DEFAULT_COLLECTION), agentId, agentType, site);
    }

    /** Register + start heartbeating against an explicit collection. */
    public static AgentSession join(MongoCollection<Document> sessions,
                                    String agentId, String agentType, String site) {
        SessionHeartbeat hb = new SessionHeartbeat(sessions, agentId, agentType, site);
        hb.start();
        return new AgentSession(hb);
    }

    public String sessionId() { return heartbeat.sessionId(); }

    /** For tests/demos: stop heartbeating WITHOUT cleanup, so the monitor detects a crash. */
    public void simulateCrash() { heartbeat.simulateCrash(); }

    /** Graceful close — removes the session doc (called automatically by try-with-resources). */
    @Override
    public void close() { heartbeat.deregister(); }

    /** One-time setup on the default {@code agentSessions} collection. */
    public static void ensureIndexes(MongoDatabase db) {
        ensureIndexes(db, DEFAULT_COLLECTION);
    }

    /**
     * One-time setup. Call once at deployment (or app startup). Pushes cleanup and
     * detection support onto MongoDB so the application maintains none of it:
     *   - TTL on expiresAt   → MongoDB auto-removes a session the instant it lapses.
     *                          This IS the ephemeral-node cleanup; nothing in your code
     *                          deletes sessions.
     *   - {agentType, status} → "any live instance of this type?" lookups for recovery.
     *   - pre/post images     → lets {@link SessionMonitor}'s change stream read a
     *                          deleted session's fields (agentType/site/lastHeartbeat)
     *                          and tell a crash apart from a graceful exit.
     */
    public static void ensureIndexes(MongoDatabase db, String collectionName) {
        MongoCollection<Document> sessions = db.getCollection(collectionName);

        sessions.createIndex(Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));
        sessions.createIndex(Indexes.ascending("agentType", "status"));

        enablePreImages(db, collectionName);
    }

    /**
     * Enable change-stream pre-images on the sessions collection (idempotent; MongoDB 6.0+).
     * The monitor needs these to read a reaped session's fields on the delete event.
     *
     * This is a privileged, one-time DDL step ({@code collMod}) — a plain read/write
     * application user typically lacks it. It is intentionally best-effort: if the user
     * is unauthorized we log guidance and continue, so agents still register and the TTL
     * still cleans up. A DBA should run it once (or grant the setup user {@code dbAdmin}).
     */
    public static void enablePreImages(MongoDatabase db, String collectionName) {
        try {
            db.runCommand(new Document("collMod", collectionName)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));
        } catch (MongoCommandException e) {
            if (e.getErrorCode() == 13 /* Unauthorized */) {
                System.err.println("[agent-session] WARNING: could not enable change-stream "
                        + "pre-images on " + db.getName() + "." + collectionName + " — the DB user "
                        + "lacks the collMod privilege. SessionMonitor detection needs pre-images; "
                        + "have a DBA run once (or grant dbAdmin):\n"
                        + "    db.runCommand({ collMod: \"" + collectionName
                        + "\", changeStreamPreAndPostImages: { enabled: true } })");
            } else {
                throw e;
            }
        }
    }
}

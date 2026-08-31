package com.ibm.verify.session;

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

    /**
     * One-time index setup. Call once at deployment (or app startup):
     *   - TTL on expiresAt      → bounds collection growth (the ZK-ephemeral cleanup)
     *   - {agentType, status}   → "any live instance of this type?" lookups
     *   - lastHeartbeat         → the monitor's lease sweep
     */
    public static void ensureIndexes(MongoCollection<Document> sessions) {
        sessions.createIndex(Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));
        sessions.createIndex(Indexes.ascending("agentType", "status"));
        sessions.createIndex(Indexes.ascending("lastHeartbeat"));
    }
}

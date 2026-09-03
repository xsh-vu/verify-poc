package com.ibm.verify.session;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.time.LocalTime;

/**
 * SessionMonitorApp — a ready-to-run standalone crash detector.
 *
 * Point it at the same database the agents heartbeat into; it requires ZERO code in
 * the agents. The default listener logs each loss; replace it (or copy this class)
 * with your recovery action — the marked block is the only thing you change.
 *
 * Run:
 *   MONGODB_URI="$CONN" java -cp agent-session.jar:mongodb-driver-sync.jar \
 *       com.ibm.verify.session.SessionMonitorApp
 *   # or, from the POC's shaded jar (driver already bundled):
 *   MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar \
 *       com.ibm.verify.session.SessionMonitorApp
 *
 * Env: MONGODB_URI (required), MONGO_DB (default verify-demo),
 *      SESSIONS_COLLECTION (default agentSessions).
 */
public final class SessionMonitorApp {

    public static void main(String[] args) {
        String uri = System.getenv("MONGODB_URI");
        if (uri == null || uri.isBlank()) {
            System.err.println("ERROR: MONGODB_URI environment variable is required.");
            System.exit(1);
        }
        String dbName = env("MONGO_DB", "verify-demo");
        String coll   = env("SESSIONS_COLLECTION", AgentSession.DEFAULT_COLLECTION);

        try (MongoClient client = MongoClients.create(uri)) {
            MongoDatabase database = client.getDatabase(dbName);
            MongoCollection<Document> sessions = database.getCollection(coll);
            AgentSession.ensureIndexes(database, coll);

            // ── The follow-up action ──────────────────────────────────────────
            // Replace this body with your recovery logic.
            SessionListener listener = ev -> {
                System.out.println(ts() + " OFFLINE  " + ev.agentId
                        + " (" + ev.agentType + " @ " + ev.site + ")"
                        + "  no heartbeat for " + ev.millisSinceHeartbeat + "ms"
                        + "  [" + ev.remainingAliveOfType + " of type still alive]");
                if (ev.allInstancesDown()) {
                    System.out.println(ts() + " ALL " + ev.agentType
                            + " INSTANCES DOWN — insert failover action here");
                }
            };

            SessionMonitor monitor = new SessionMonitor(sessions, listener);
            Runtime.getRuntime().addShutdownHook(new Thread(monitor::shutdown));

            System.out.println(ts() + " session monitor watching " + dbName + "." + coll
                    + "  (change-stream delete events; TTL-driven expiry)");
            monitor.run();   // blocks until shutdown
        }
    }

    private static String env(String k, String def) {
        String v = System.getenv(k);
        return v != null ? v : def;
    }

    private static String ts() {
        return LocalTime.now().toString().substring(0, 12);
    }
}

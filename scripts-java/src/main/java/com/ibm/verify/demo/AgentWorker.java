package com.ibm.verify.demo;

import com.ibm.verify.session.SessionHeartbeat;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.time.LocalTime;
import java.util.Date;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * AgentWorker — a single consumer-group participant.
 *
 * Opens its own MongoDB change stream on jobQueue, watches for INSERT events
 * on PENDING documents, and races to claim each job via an atomic CAS
 * findOneAndUpdate. Only the thread that wins the race processes the job;
 * all others silently continue watching.
 *
 * Lifecycle:
 *   new AgentWorker(id, collection, store)  →  thread.start()  →  shutdown()
 */
public class AgentWorker implements Runnable {

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST    = "\u001B[0m";
    static final String BOLD   = "\u001B[1m";
    static final String DIM    = "\u001B[2m";
    static final String GREEN  = "\u001B[32m";
    static final String RED    = "\u001B[31m";
    static final String CYAN   = "\u001B[36m";
    static final String YELLOW = "\u001B[33m";

    // ── Config from env ───────────────────────────────────────────────────────
    static final long   WORK_MIN_MS = longEnv("WORK_MIN_MS", 1_000);
    static final long   WORK_MAX_MS = longEnv("WORK_MAX_MS", 5_000);
    static final double FAIL_RATE   = doubleEnv("FAIL_RATE",  0.10);

    private static long   longEnv(String k, long   def) { String v = System.getenv(k); return v != null ? Long.parseLong(v)   : def; }
    private static double doubleEnv(String k, double def) { String v = System.getenv(k); return v != null ? Double.parseDouble(v) : def; }

    // ── Instance state ────────────────────────────────────────────────────────
    final String agentId;
    private final String agentType;
    private final String site;
    private final MongoCollection<Document> jobQueue;
    private final ObservabilityStore        store;
    private final SessionHeartbeat          heartbeat;
    private final Random                    rng   = new Random();
    private final AtomicBoolean             running = new AtomicBoolean(true);

    // Held so shutdown() can interrupt the blocking cursor.next() call
    private volatile ChangeStreamIterable<Document> cursor;

    public AgentWorker(String agentId,
                       MongoCollection<Document> jobQueue,
                       MongoCollection<Document> sessions,
                       ObservabilityStore store,
                       String agentType,
                       String site) {
        this.agentId   = agentId;
        this.agentType = agentType;
        this.site      = site;
        this.jobQueue  = jobQueue;
        this.store     = store;
        this.heartbeat = new SessionHeartbeat(sessions, agentId, agentType, site);
    }

    // ── Runnable ──────────────────────────────────────────────────────────────
    @Override
    public void run() {
        heartbeat.start();   // register session + begin heartbeats (ZK ephemeral-node equivalent)
        System.out.println(ts() + " " + YELLOW + BOLD
                + "[" + agentId + "] change stream open" + RST);

        // Pipeline: only INSERT events (full document is always present for inserts)
        List<Bson> pipeline = List.of(
                Aggregates.match(Filters.eq("operationType", "insert"))
        );

        cursor = jobQueue.watch(pipeline)
                         .fullDocument(FullDocument.DEFAULT);  // inserts carry full doc

        try {
            for (ChangeStreamDocument<Document> event : cursor) {
                if (!running.get()) break;

                Document fullDoc = event.getFullDocument();
                if (fullDoc == null) continue;

                Object id     = fullDoc.get("_id");
                String status = fullDoc.getString("status");

                // Only attempt claim on PENDING documents
                if (!"PENDING".equals(status)) continue;

                attemptClaim(id);
            }
        } catch (Exception e) {
            // Cursor was closed by shutdown() — normal exit path
            if (running.get()) {
                System.err.println(ts() + " " + RED
                        + "[" + agentId + "] unexpected stream error: " + e.getMessage() + RST);
            }
        }

        System.out.println(ts() + " " + DIM + "[" + agentId + "] stopped" + RST);
    }

    /**
     * Atomically claim the job. Returns immediately if another agent won.
     */
    private void attemptClaim(Object jobId) {
        Date now = new Date();

        // CAS: only update if status is still PENDING — first writer wins
        Document claimed = jobQueue.findOneAndUpdate(
                Filters.and(
                        Filters.eq("_id", jobId),
                        Filters.eq("status", "PENDING")
                ),
                Updates.combine(
                        Updates.set("status",    "PROCESSING"),
                        Updates.set("claimedBy", agentId),
                        Updates.set("claimedAt", now)
                ),
                new FindOneAndUpdateOptions().returnDocument(
                        com.mongodb.client.model.ReturnDocument.AFTER)
        );

        if (claimed == null) {
            // Lost the race — another agent claimed it first
            return;
        }

        System.out.println(ts() + " " + CYAN
                + "[" + agentId + "] claimed  " + jobId + RST);

        // Simulate work
        long workMs = WORK_MIN_MS + (long) (rng.nextDouble() * (WORK_MAX_MS - WORK_MIN_MS));
        try { Thread.sleep(workMs); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }

        // Determine outcome
        boolean failed = rng.nextDouble() < FAIL_RATE;
        String  outcome = failed ? "FAILED" : "DONE";

        Bson finalUpdate = failed
                ? Updates.combine(
                        Updates.set("status",        "FAILED"),
                        Updates.set("processedAt",   new Date()),
                        Updates.set("failureReason", "simulated failure"))
                : Updates.combine(
                        Updates.set("status",      "DONE"),
                        Updates.set("processedAt", new Date()));

        jobQueue.updateOne(Filters.eq("_id", jobId), finalUpdate);

        if (failed) {
            System.out.println(ts() + " " + RED
                    + "[" + agentId + "] FAILED   " + jobId
                    + "  (" + workMs + "ms)" + RST);
        } else {
            System.out.println(ts() + " " + GREEN
                    + "[" + agentId + "] DONE     " + jobId
                    + "  (" + workMs + "ms)" + RST);
        }

        store.recordJobOutcome(agentId, jobId.toString(), outcome);
    }

    // ── Shutdown ──────────────────────────────────────────────────────────────
    /** Graceful stop — remove the session doc (like a clean ZK session close). */
    public void shutdown() {
        running.set(false);
        heartbeat.deregister();
        ChangeStreamIterable<Document> c = cursor;
        if (c != null) {
            try { c.cursor().close(); } catch (Exception ignored) {}
        }
    }

    /** Simulate a hard crash — stop heartbeating but leave the session doc to go
     *  stale, so SessionMonitor (then the TTL index) detects the loss like a real
     *  process death. Used by the /agents/{id}/kill demo endpoint. */
    public void simulateCrash() {
        running.set(false);
        heartbeat.simulateCrash();
        ChangeStreamIterable<Document> c = cursor;
        if (c != null) {
            try { c.cursor().close(); } catch (Exception ignored) {}
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────
    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
}

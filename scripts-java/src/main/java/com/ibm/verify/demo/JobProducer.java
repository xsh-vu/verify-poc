package com.ibm.verify.demo;

import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.time.LocalTime;
import java.util.Date;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * JobProducer — continuously inserts PENDING jobs into jobQueue.
 *
 * Runs as a background daemon thread. Inserts one document every
 * PRODUCE_INTERVAL_MS milliseconds so agents always have a steady
 * stream of work during elasticity demos.
 */
public class JobProducer implements Runnable {

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST  = "\u001B[0m";
    static final String DIM  = "\u001B[2m";
    static final String CYAN = "\u001B[36m";

    // ── Config from env ───────────────────────────────────────────────────────
    static final long PRODUCE_INTERVAL_MS = longEnv("PRODUCE_INTERVAL_MS", 2_000);

    private static long longEnv(String k, long def) {
        String v = System.getenv(k);
        return v != null ? Long.parseLong(v) : def;
    }

    // ── Instance state ────────────────────────────────────────────────────────
    private final MongoCollection<Document> jobQueue;
    private final AtomicBoolean             running = new AtomicBoolean(true);

    public JobProducer(MongoCollection<Document> jobQueue) {
        this.jobQueue = jobQueue;
    }

    // ── Runnable ──────────────────────────────────────────────────────────────
    @Override
    public void run() {
        System.out.println(ts() + " " + DIM + "[producer] started — interval "
                + PRODUCE_INTERVAL_MS + "ms" + RST);

        while (running.get()) {
            try {
                ObjectId id  = new ObjectId();
                Document doc = new Document("_id", id)
                        .append("status",    "PENDING")
                        .append("createdAt", new Date());

                jobQueue.insertOne(doc);

                System.out.println(ts() + " " + DIM
                        + "[producer] inserted  " + CYAN + id + RST);

                Thread.sleep(PRODUCE_INTERVAL_MS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                if (running.get()) {
                    System.err.println(ts() + " [producer] error: " + e.getMessage());
                }
                break;
            }
        }

        System.out.println(ts() + " " + DIM + "[producer] stopped" + RST);
    }

    // ── Shutdown ──────────────────────────────────────────────────────────────
    public void shutdown() {
        running.set(false);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────
    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
}

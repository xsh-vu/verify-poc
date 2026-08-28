package com.ibm.verify.demo;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import org.bson.Document;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * JobSeeder — bootstraps the jobQueue collection.
 *
 * Creates an index on { status: 1 } for fast CAS claims, then optionally
 * inserts an initial batch of PENDING jobs so agents have work immediately
 * before the JobProducer kicks in.
 */
public class JobSeeder {

    // ── ANSI colors (matches WatchWaves style) ────────────────────────────────
    static final String RST   = "\u001B[0m";
    static final String GREEN = "\u001B[32m";
    static final String DIM   = "\u001B[2m";

    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }

    private final MongoCollection<Document> jobQueue;
    private final int batchSize;

    public JobSeeder(MongoCollection<Document> jobQueue, int batchSize) {
        this.jobQueue  = jobQueue;
        this.batchSize = batchSize;
    }

    /**
     * Ensures the status index exists and inserts an initial batch of PENDING jobs.
     * Safe to call even if the collection already has documents.
     */
    public void run() {
        // Ensure index on status for fast CAS claim queries
        jobQueue.createIndex(Indexes.ascending("status"),
                new IndexOptions().background(true));

        System.out.println(ts() + " " + DIM + "[seeder] index on { status } ensured" + RST);

        // Insert initial batch
        if (batchSize <= 0) return;

        List<Document> batch = new ArrayList<>(batchSize);
        for (int i = 0; i < batchSize; i++) {
            batch.add(new Document("status", "PENDING")
                    .append("createdAt", new Date()));
        }
        jobQueue.insertMany(batch);

        System.out.println(ts() + " " + GREEN
                + "[seeder] inserted " + batchSize + " PENDING jobs" + RST);
    }
}

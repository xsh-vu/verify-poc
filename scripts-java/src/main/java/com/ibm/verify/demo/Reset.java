package com.ibm.verify.demo;

// Reset.java — resets operational state without touching tenants
//
// Drops tasks, operations, agentHeartbeats and re-seeds them for op-demo-001.
// Leaves the tenants collection intact so the 20,000-tenant query demo is ready
// immediately without waiting for a full reseed.
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.Reset

import com.mongodb.client.*;
import com.mongodb.client.model.*;
import org.bson.Document;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Reset {

    static final String URI   = System.getenv("MONGODB_URI");
    static final String OP_ID = "op-demo-001";

    public static void main(String[] args) {
        if (URI == null) { System.err.println("Set MONGODB_URI"); System.exit(1); }

        try (MongoClient client = MongoClients.create(URI)) {
            MongoDatabase db = client.getDatabase("verify_demo");

            MongoCollection<Document> tasks      = db.getCollection("tasks");
            MongoCollection<Document> ops        = db.getCollection("operations");
            MongoCollection<Document> heartbeats = db.getCollection("agentHeartbeats");

            // Retrieve tenant-0000's id to keep the operation linked to the same tenant
            MongoCollection<Document> tenants = db.getCollection("tenants");
            Document tenant0 = tenants.find(Filters.eq("hostname", "tenant-0000"))
                .projection(Projections.include("id"))
                .first();
            String tenantId = tenant0 != null ? tenant0.getString("id") : UUID.randomUUID().toString();

            // ── Drop and recreate ─────────────────────────────────────────────
            tasks.drop();
            ops.drop();
            heartbeats.drop();

            tasks.createIndex(Indexes.ascending("operationId", "wave", "statusCode"));
            heartbeats.createIndex(Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));

            // ── Seed operation ────────────────────────────────────────────────
            long now = System.currentTimeMillis();

            ops.insertOne(new Document("_id", OP_ID)
                .append("tenantId",        tenantId)
                .append("currentWave",     1)
                .append("totalWaves",      3)
                .append("waveAgentCounts", List.of(3, 2, 1))
                .append("completedAgents", new ArrayList<>())
                .append("waveState",       "in_progress")
                .append("updatedAt",       new Date())
            );

            // ── Seed wave-1 tasks ─────────────────────────────────────────────
            List<String> wave1Agents = List.of("CLOUDTA", "DPCM", "ENVOPS");

            tasks.insertMany(
                wave1Agents.stream().map(agent -> new Document()
                    .append("operationId",     OP_ID)
                    .append("operation",       "create")
                    .append("wave",            1)
                    .append("owner",           agent)
                    .append("statusCode",      0)
                    .append("message",         null)
                    .append("failedOperation", null)
                    .append("failingAgent",    null)
                    .append("taskCreateTime",  now)
                    .append("agentStartTime",  0L)
                    .append("agentEndTime",    0L)
                ).collect(Collectors.toList()),
                new InsertManyOptions().ordered(false)
            );

            // ── Seed agentHeartbeats ──────────────────────────────────────────
            Date heartbeatExpiry = new Date(now + 60_000);

            heartbeats.insertMany(
                wave1Agents.stream().map(agent -> new Document()
                    .append("_id",           OP_ID + ":" + agent)
                    .append("operationId",   OP_ID)
                    .append("agentId",       agent)
                    .append("wave",          1)
                    .append("lastRenewedAt", new Date())
                    .append("expiresAt",     heartbeatExpiry)
                ).collect(Collectors.toList()),
                new InsertManyOptions().ordered(false)
            );

            System.out.println("Reset complete. tenants untouched.");
            System.out.println("  operations      — " + OP_ID + "  (currentWave:1, waveState:in_progress)");
            System.out.println("  tasks           — CLOUDTA / DPCM / ENVOPS  (wave 1, statusCode 0)");
            System.out.println("  agentHeartbeats — CLOUDTA / DPCM / ENVOPS  (wave 1, 60s TTL)");
        }
    }
}

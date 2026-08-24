package com.ibm.verify.demo;

// Seed.java — Java conversion of seed.mongosh.js
//
// Drops and recreates all four collections, creates indexes,
// seeds 19,500 tenants, op-demo-001 operation, wave-1 tasks,
// and agentHeartbeats. Safe to re-run.
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.Seed

import com.mongodb.client.*;
import com.mongodb.client.model.*;
import org.bson.Document;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Seed {

    static final String URI        = System.getenv("MONGODB_URI");
    static final String OP_ID      = "op-demo-001";
    static final int    NUM_TENANTS = 20_000;
    static final int    BATCH_SIZE  = 500;   // insert in batches to avoid large payloads

    static final String[] STATUS_POOL = {
        "active","active","active","active","active","created","suspended","deleted"
    };

    static final Map<String, String> GEO_REGIONS = Map.of(
        "NorthAmerica", "us-east-1",
        "Europe",       "eu-west-1",
        "Japan",        "ap-northeast-1"
    );

    // Weighted: 50% NA, 30% EU, 20% JP — deterministic by index
    static String pickGeo(int i) {
        int r = i % 10;
        if (r < 5) return "NorthAmerica";
        if (r < 8) return "Europe";
        return "Japan";
    }

    public static void main(String[] args) {
        if (URI == null) { System.err.println("Set MONGODB_URI"); System.exit(1); }

        try (MongoClient client = MongoClients.create(URI)) {
            MongoDatabase        db             = client.getDatabase("verify_demo");
            MongoCollection<Document> tenants   = db.getCollection("tenants");
            MongoCollection<Document> tasks     = db.getCollection("tasks");
            MongoCollection<Document> ops       = db.getCollection("operations");
            MongoCollection<Document> heartbeats= db.getCollection("agentHeartbeats");

            // ── Drop collections ──────────────────────────────────────────────
            System.out.print("Dropping collections... ");
            tenants.drop(); tasks.drop(); ops.drop(); heartbeats.drop();
            System.out.println("done.");

            // ── Indexes ───────────────────────────────────────────────────────
            System.out.print("Creating indexes... ");

            tenants.createIndex(Indexes.ascending("hostname"),
                new IndexOptions().unique(true));
            tenants.createIndex(Indexes.ascending("id"),
                new IndexOptions().unique(true));
            tenants.createIndex(Indexes.ascending("tenantPlans"));
            tenants.createIndex(Indexes.ascending("geography", "status"));
            // Compound (key,value) — single-field won't satisfy $elemMatch on value
            tenants.createIndex(Indexes.ascending("extendedData.key", "extendedData.value"));
            tenants.createIndex(Indexes.ascending("planAttributes.key", "planAttributes.value"));
            tasks.createIndex(Indexes.ascending("operationId", "wave", "statusCode"));
            heartbeats.createIndex(Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));

            System.out.println("done.");

            // ── Seed tenants ──────────────────────────────────────────────────
            System.out.printf("Seeding %,d tenants in batches of %d...%n", NUM_TENANTS, BATCH_SIZE);

            long    now           = System.currentTimeMillis();
            String  demoTenantId = UUID.randomUUID().toString();
            Random  rng          = new Random();

            int fedRampCount = 0, mfaCount = 0, vanityCount = 0;
            List<Document> batch = new ArrayList<>(BATCH_SIZE);

            for (int i = 0; i < NUM_TENANTS; i++) {
                String  n         = String.format("%04d", i);
                boolean isTrial   = (i % 11 == 10);
                boolean isFedRamp = rng.nextDouble() < 0.03;
                boolean hasMfa    = rng.nextDouble() < 0.70;
                boolean hasVanity = rng.nextDouble() < 0.15;
                String  geo       = pickGeo(i);
                String  status    = STATUS_POOL[i % STATUS_POOL.length];

                if (isFedRamp) fedRampCount++;
                if (hasMfa)    mfaCount++;
                if (hasVanity) vanityCount++;

                // extendedData key-value array
                List<Document> extendedData = new ArrayList<>();
                extendedData.add(new Document("key", "partitionId")
                    .append("value", String.valueOf(i % 50)));
                extendedData.add(new Document("key", "IS_FEDRAMP_TENANT")
                    .append("value", isFedRamp ? "true" : "false"));
                if (hasVanity) {
                    extendedData.add(new Document("key", "vanity_hostnames")
                        .append("value", "custom-" + n + ".verify.example.com"));
                }

                // planAttributes key-value array
                List<Document> planAttributes = List.of(
                    new Document("key", "mfa.authn")
                        .append("value", hasMfa ? "true" : "false"),
                    new Document("key", "datapower.requestRateTier")
                        .append("value", "Normal"),
                    new Document("key", "sso.enabled")
                        .append("value", (i % 4 == 0) ? "true" : "false"),
                    new Document("key", "user.directory")
                        .append("value", (i % 3 == 0) ? "cloud" : "on-prem")
                );

                List<String> plans = isTrial
                    ? List.of("TRIAL_BASE")
                    : List.of("ISV_PAID_SUBSCRIPTION", "NOTIFICATION_UNLIMITED");

                List<Document> partNumbers = isTrial ? List.of() : List.of(
                    new Document("partnumber", "D0231ZX")
                        .append("quantity", 1500)
                        .append("contractStartDate", now - 365L * 86400000)
                        .append("contractEndDate",   now + 365L * 86400000)
                        .append("plans", List.of("ISV_PAID_SUBSCRIPTION_BASE", "NOTIFICATION_UNLIMITED"))
                        .append("version", "1.0")
                );

                Document doc = new Document()
                    .append("hostname",                    "tenant-" + n)
                    .append("primaryURL",                  "tenant-" + n + ".dev.verify.example.com")
                    .append("contact",                     new Document("id", "{enc1}contact-" + i))
                    .append("company",                     "Company_" + (i % 25))
                    .append("geography",                   geo)
                    .append("region",                      GEO_REGIONS.get(geo))
                    .append("registryPasswordHash",        "Default")
                    .append("trialExpiration",             isTrial ? now + 30L * 86400000 : 0L)
                    .append("purchasedUserCount",          isTrial ? 0 : 1200)
                    .append("verifyEmployeeCount",         340)
                    .append("verifyEligibleParticipants",  0)
                    .append("connectEligibleParticipants", 0)
                    .append("planAttributeOverrides",      List.of(
                        new Document("key", "customer.type")
                            .append("value", isTrial ? "Trial" : "Paid")))
                    .append("tenantPlans",                 plans)
                    .append("extendedData",                extendedData)
                    .append("planAttributes",              planAttributes)
                    .append("partNumbers",                 partNumbers)
                    .append("attributeLock",               new Document())
                    .append("status",                      status)
                    .append("is_active",                   "active".equals(status))
                    .append("version",                     "2.99")
                    .append("createdDateTime",             now - (long)(rng.nextInt(730)) * 86400000)
                    .append("lastUpdatedDateTime",         now)
                    .append("id",                          i == 0 ? demoTenantId : UUID.randomUUID().toString());

                batch.add(doc);

                // Flush batch
                if (batch.size() == BATCH_SIZE || i == NUM_TENANTS - 1) {
                    tenants.insertMany(batch, new InsertManyOptions().ordered(false));
                    System.out.printf("  inserted %,d / %,d%n", Math.min((i + 1), NUM_TENANTS), NUM_TENANTS);
                    batch.clear();
                }
            }

            System.out.printf("%nSeeded %,d tenants:%n", NUM_TENANTS);
            System.out.printf("  FedRAMP (IS_FEDRAMP_TENANT=true) : %d  (%.1f%%)  target ~3%%%n",
                fedRampCount, fedRampCount * 100.0 / NUM_TENANTS);
            System.out.printf("  MFA     (mfa.authn=true)         : %d  (%.1f%%)  target ~70%%%n",
                mfaCount, mfaCount * 100.0 / NUM_TENANTS);
            System.out.printf("  Vanity  (vanity_hostnames key)   : %d  (%.1f%%)  target ~15%%%n",
                vanityCount, vanityCount * 100.0 / NUM_TENANTS);

            // ── Seed operation ────────────────────────────────────────────────
            ops.insertOne(new Document("_id", OP_ID)
                .append("tenantId",        demoTenantId)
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

            // ── Seed agentHeartbeats (wave 1) ─────────────────────────────────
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

            System.out.println("\nSeeded:");
            System.out.println("  operations      — op-demo-001  (currentWave:1, waveState:in_progress)");
            System.out.println("  tasks           — CLOUDTA / DPCM / ENVOPS  (wave 1, statusCode 0)");
            System.out.println("  agentHeartbeats — CLOUDTA / DPCM / ENVOPS  (wave 1, 60s TTL)");
            System.out.println("\nDone. Ready for WatchWaves and WatchHierarchy.");
        }
    }
}

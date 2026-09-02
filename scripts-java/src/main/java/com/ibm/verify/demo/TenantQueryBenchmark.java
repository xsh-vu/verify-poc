package com.ibm.verify.demo;

// TenantQueryBenchmark.java
//
// Benchmarks query performance across key fields in the `tenants` collection:
//  1. Point query by hostname (exact match, unique index)
//  2. Array query by plan in tenantPlans (e.g. ISV_PAID_SUBSCRIPTION_BASE, TRIAL_BASE, CIC_ENTERPRISE)
//  3. Array-of-subdocuments query by extendedData key/value (e.g. IS_FEDRAMP_TENANT=true, tms_operations_user)
//  4. Compound / Single field query by geography (+ optional status)
//
// For each query scenario, measures:
//  - Latency percentiles: min, p50, p90, p95, p99, max, mean
//  - MongoDB Query Execution Plan / Explain Plan (executionStages, indexName, keysExamined, docsExamined)
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.TenantQueryBenchmark
//
// Optional env vars:
//   WARMUP_ITERATIONS   — number of warmup iterations per query (default: 50)
//   MEASURE_ITERATIONS  — number of measured iterations per query (default: 200)
//   DB_NAME             — MongoDB database name (default: verify-demo)
//   COLL_NAME           — Collection name (default: tenants)

import com.mongodb.client.*;
import com.mongodb.client.model.Filters;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

public class TenantQueryBenchmark {

    static final String URI                = System.getenv("MONGODB_URI");
    static final int    WARMUP_ITERS       = Integer.parseInt(System.getenv().getOrDefault("WARMUP_ITERATIONS",  "10"));
    static final int    MEASURE_ITERS      = Integer.parseInt(System.getenv().getOrDefault("MEASURE_ITERATIONS", "200"));
    static final String DB_NAME            = System.getenv().getOrDefault("DB_NAME",            "verify-demo");
    static final String COLL_NAME          = System.getenv().getOrDefault("COLL_NAME",          "tenants");

    // ── ANSI styling ─────────────────────────────────────────────────────────
    static final String RST    = "\u001B[0m";
    static final String BOLD   = "\u001B[1m";
    static final String DIM    = "\u001B[2m";
    static final String GREEN  = "\u001B[32m";
    static final String CYAN   = "\u001B[36m";
    static final String YELLOW = "\u001B[33m";
    static final String RED    = "\u001B[31m";
    static final String BLUE   = "\u001B[34m";
    static final String BAR    = DIM + "─".repeat(88) + RST;
    static final String DBAR   = BOLD + "═".repeat(88) + RST;

    // ── Scenario definitions ────────────────────────────────────────────────
    interface FilterSupplier {
        Bson get();
    }

    record QueryScenario(
        String id,
        String name,
        String description,
        FilterSupplier filterSupplier,
        boolean fetchAllDocs,
        int limitDocs          // 0 = no limit (fetch all / first-only per fetchAllDocs)
    ) {
        // Convenience constructor for existing callers that don't set a limit
        QueryScenario(String id, String name, String description,
                      FilterSupplier filterSupplier, boolean fetchAllDocs) {
            this(id, name, description, filterSupplier, fetchAllDocs, 0);
        }
    }

    record LatencyStats(
        long minUs,
        long p50Us,
        long p90Us,
        long p95Us,
        long p99Us,
        long maxUs,
        double meanUs,
        int sampleCount,
        int docsReturned
    ) {
        public double minMs()  { return minUs  / 1000.0; }
        public double p50Ms()  { return p50Us  / 1000.0; }
        public double p90Ms()  { return p90Us  / 1000.0; }
        public double p95Ms()  { return p95Us  / 1000.0; }
        public double p99Ms()  { return p99Us  / 1000.0; }
        public double maxMs()  { return maxUs  / 1000.0; }
        public double meanMs() { return meanUs / 1000.0; }
    }

    record ExecutionStats(
        String winningPlanStage,
        String indexName,
        long nReturned,
        long executionTimeMillis,
        long totalKeysExamined,
        long totalDocsExamined,
        boolean indexUsed
    ) {}

    // ── Benchmark runner for one scenario ───────────────────────────────────
    static LatencyStats measureLatency(MongoCollection<Document> collection, QueryScenario scenario) {
        // Warmup phase
        for (int i = 0; i < WARMUP_ITERS; i++) {
            Bson filter = scenario.filterSupplier().get();
            FindIterable<Document> iterable = collection.find(filter);
            if (scenario.limitDocs() > 0) iterable = iterable.limit(scenario.limitDocs());
            try (MongoCursor<Document> cursor = iterable.iterator()) {
                if (scenario.fetchAllDocs()) {
                    while (cursor.hasNext()) cursor.next();
                } else {
                    if (cursor.hasNext()) cursor.next();
                }
            }
        }

        // Measurement phase
        long[] latenciesUs = new long[MEASURE_ITERS];
        int lastDocCount = 0;

        for (int i = 0; i < MEASURE_ITERS; i++) {
            Bson filter = scenario.filterSupplier().get();
            int count = 0;
            long start = System.nanoTime();
            FindIterable<Document> iterable = collection.find(filter);
            if (scenario.limitDocs() > 0) iterable = iterable.limit(scenario.limitDocs());
            try (MongoCursor<Document> cursor = iterable.iterator()) {
                if (scenario.fetchAllDocs()) {
                    while (cursor.hasNext()) {
                        cursor.next();
                        count++;
                    }
                } else {
                    if (cursor.hasNext()) {
                        cursor.next();
                        count = 1;
                    }
                }
            }
            long durationUs = (System.nanoTime() - start) / 1000;
            latenciesUs[i] = durationUs;
            lastDocCount = count;
        }

        Arrays.sort(latenciesUs);
        long sum = 0;
        for (long l : latenciesUs) sum += l;
        double mean = (double) sum / MEASURE_ITERS;

        return new LatencyStats(
            latenciesUs[0],
            latenciesUs[(int) (MEASURE_ITERS * 0.50)],
            latenciesUs[(int) (MEASURE_ITERS * 0.90)],
            latenciesUs[(int) (MEASURE_ITERS * 0.95)],
            latenciesUs[Math.min((int) (MEASURE_ITERS * 0.99), MEASURE_ITERS - 1)],
            latenciesUs[MEASURE_ITERS - 1],
            mean,
            MEASURE_ITERS,
            lastDocCount
        );
    }

    // ── MongoDB Explain helper ──────────────────────────────────────────────
    static ExecutionStats extractExplain(MongoCollection<Document> collection, Bson filter) {
        try {
            Document explain = collection.find(filter).explain(com.mongodb.ExplainVerbosity.EXECUTION_STATS);
            Document execStats = explain.get("executionStats", Document.class);
            if (execStats == null) {
                return new ExecutionStats("UNKNOWN", "N/A", 0, 0, 0, 0, false);
            }

            long nReturned = execStats.getInteger("nReturned", 0);
            long executionTimeMillis = execStats.getInteger("executionTimeMillis", 0);
            long totalKeysExamined = execStats.getInteger("totalKeysExamined", 0);
            long totalDocsExamined = execStats.getInteger("totalDocsExamined", 0);

            Document executionStages = execStats.get("executionStages", Document.class);
            String stage = "UNKNOWN";
            String indexName = "COLLSCAN";
            boolean indexUsed = false;

            if (executionStages != null) {
                stage = executionStages.getString("stage");
                indexName = findIndexNameInPlan(executionStages);
                if (indexName != null && !indexName.isEmpty()) {
                    indexUsed = true;
                } else {
                    indexName = stage != null && stage.contains("COLLSCAN") ? "COLLSCAN (No Index)" : "N/A";
                }
            }

            return new ExecutionStats(stage, indexName, nReturned, executionTimeMillis, totalKeysExamined, totalDocsExamined, indexUsed);
        } catch (Exception e) {
            return new ExecutionStats("ERROR: " + e.getMessage(), "N/A", 0, 0, 0, 0, false);
        }
    }

    static String findIndexNameInPlan(Document stageDoc) {
        if (stageDoc == null) return null;
        if (stageDoc.containsKey("indexName")) {
            return stageDoc.getString("indexName");
        }
        if (stageDoc.containsKey("inputStage")) {
            Document input = stageDoc.get("inputStage", Document.class);
            String found = findIndexNameInPlan(input);
            if (found != null) return found;
        }
        if (stageDoc.containsKey("inputStages")) {
            @SuppressWarnings("unchecked")
            List<Document> inputs = (List<Document>) stageDoc.get("inputStages", List.class);
            if (inputs != null) {
                for (Document in : inputs) {
                    String found = findIndexNameInPlan(in);
                    if (found != null) return found;
                }
            }
        }
        return null;
    }

    // ═════════════════════════════════════════════════════════════════════════
    public static void main(String[] args) {
        if (URI == null || URI.isBlank()) {
            System.err.println("ERROR: MONGODB_URI is not set.");
            System.exit(1);
        }

        System.out.println(DBAR);
        System.out.printf("%s%s  IBM Security Verify — Tenants Query Performance Analysis%s%n", BOLD, CYAN, RST);
        System.out.println(DBAR);
        System.out.printf("  Database:            %s%s%s%n", BOLD, DB_NAME, RST);
        System.out.printf("  Collection:          %s%s%s%n", BOLD, COLL_NAME, RST);
        System.out.printf("  Warmup Iterations:   %d%n", WARMUP_ITERS);
        System.out.printf("  Measured Iterations: %d%n", MEASURE_ITERS);
        System.out.println(BAR);

        try (MongoClient client = MongoClients.create(URI)) {
            MongoDatabase db = client.getDatabase(DB_NAME);
            MongoCollection<Document> coll = db.getCollection(COLL_NAME);

            long totalTenants = coll.countDocuments();
            System.out.printf("  Total Documents in Collection: %s%,d%s%n", GREEN, totalTenants, RST);
            System.out.println();

            // List of test queries reflecting user requirements:
            // 1. Hostname query (randomized & fixed)
            // 2. Specific plans (ISV_PAID_SUBSCRIPTION_BASE, TRIAL_BASE, CIC_ENTERPRISE)
            // 3. Extended data queries (IS_FEDRAMP_TENANT=true, tms_operations_user)
            // 4. Geography queries (single field & compound with status)
            List<QueryScenario> scenarios = List.of(
                // ── 1. Hostname Queries ──────────────────────────────────────
                new QueryScenario(
                    "Q1.1",
                    "Hostname (Exact Point Lookup)",
                    "Random point lookup: { hostname: 'tenant-0123' }",
                    () -> {
                        int randIdx = ThreadLocalRandom.current().nextInt((int) Math.max(1, totalTenants));
                        return Filters.eq("hostname", String.format("tenant-%04d", randIdx));
                    },
                    false
                ),
                new QueryScenario(
                    "Q1.2",
                    "Hostname (Non-existent Miss)",
                    "Cache-miss point lookup: { hostname: 'tenant-nonexistent-99999' }",
                    () -> Filters.eq("hostname", "tenant-nonexistent-99999"),
                    false
                ),

                // ── 2. Tenant Plans Queries ──────────────────────────────────
                new QueryScenario(
                    "Q2.1",
                    "Plans: ISV_PAID_SUBSCRIPTION_BASE",
                    "Multikey index scan: { tenantPlans: 'ISV_PAID_SUBSCRIPTION_BASE' } LIMIT 100",
                    () -> Filters.eq("tenantPlans", "ISV_PAID_SUBSCRIPTION_BASE"),
                    true, 100
                ),
                new QueryScenario(
                    "Q2.2",
                    "Plans: TRIAL_BASE",
                    "Multikey index scan: { tenantPlans: 'TRIAL_BASE' } LIMIT 100",
                    () -> Filters.eq("tenantPlans", "TRIAL_BASE"),
                    true, 100
                ),
                new QueryScenario(
                    "Q2.3",
                    "Plans: CIC_ENTERPRISE",
                    "Multikey index scan: { tenantPlans: 'CIC_ENTERPRISE' } LIMIT 100",
                    () -> Filters.eq("tenantPlans", "CIC_ENTERPRISE"),
                    true, 100
                ),

                // ── 3. Extended Data Queries ─────────────────────────────────
                new QueryScenario(
                    "Q3.1",
                    "Extended Data: IS_FEDRAMP_TENANT = true",
                    "ElemMatch on array: { extendedData: { $elemMatch: { key: 'IS_FEDRAMP_TENANT', value: 'true' } } } LIMIT 100",
                    () -> Filters.elemMatch("extendedData", Filters.and(Filters.eq("key", "IS_FEDRAMP_TENANT"), Filters.eq("value", "true"))),
                    true, 100
                ),
                new QueryScenario(
                    "Q3.2",
                    "Extended Data: tms_operations_user",
                    "ElemMatch on array: { extendedData: { $elemMatch: { key: 'tms_operations_user', value: '<testcase_user>' } } } LIMIT 100",
                    () -> Filters.elemMatch("extendedData", Filters.and(Filters.eq("key", "tms_operations_user"), Filters.eq("value", "<testcase_user>"))),
                    true, 100
                ),
                new QueryScenario(
                    "Q3.3",
                    "Extended Data: Key Only (tenant_preferred_lang)",
                    "Subdocument dot-notation: { 'extendedData.key': 'tenant_preferred_lang' } LIMIT 100",
                    () -> Filters.eq("extendedData.key", "tenant_preferred_lang"),
                    true, 100
                ),

                // ── 4. Geography & Status Queries ────────────────────────────
                new QueryScenario(
                    "Q4.1",
                    "Geography: NorthAmerica",
                    "Compound prefix scan: { geography: 'NorthAmerica' } LIMIT 100",
                    () -> Filters.eq("geography", "NorthAmerica"),
                    true, 100
                ),
                new QueryScenario(
                    "Q4.2",
                    "Geography: Europe (Active Only)",
                    "Compound index scan: { geography: 'Europe', status: 'active' } LIMIT 100",
                    () -> Filters.and(Filters.eq("geography", "Europe"), Filters.eq("status", "active")),
                    true, 100
                ),
                new QueryScenario(
                    "Q4.3",
                    "Geography: Japan (Suspended Only)",
                    "Compound index scan: { geography: 'Japan', status: 'suspended' } LIMIT 100",
                    () -> Filters.and(Filters.eq("geography", "Japan"), Filters.eq("status", "suspended")),
                    true, 100
                )
            );

            System.out.printf("%-6s | %-36s | %8s | %8s | %8s | %8s | %8s | %8s | %10s%n",
                "ID", "Query Scenario", "Mean", "p50", "p90", "p95", "p99", "Max", "Matched");
            System.out.println(BAR);

            List<String> reportDetails = new ArrayList<>();

            for (QueryScenario scenario : scenarios) {
                Bson sampleFilter = scenario.filterSupplier().get();
                ExecutionStats explain = extractExplain(coll, sampleFilter);
                LatencyStats stats = measureLatency(coll, scenario);

                System.out.printf("%-6s | %-36s | %6.2fms | %6.2fms | %6.2fms | %6.2fms | %6.2fms | %6.2fms | %10d%n",
                    scenario.id(),
                    scenario.name(),
                    stats.meanMs(),
                    stats.p50Ms(),
                    stats.p90Ms(),
                    stats.p95Ms(),
                    stats.p99Ms(),
                    stats.maxMs(),
                    stats.docsReturned()
                );

                String detail = String.format(
                    "  [%s] %s%s%s%n" +
                    "    Description:    %s%n" +
                    "    Index Used:     %s%s%s (Stage: %s)%n" +
                    "    Keys Examined:  %,d | Docs Examined: %,d | Matched: %,d%n" +
                    "    Latency (ms):   min=%.2f | p50=%.2f | p90=%.2f | p95=%.2f | p99=%.2f | max=%.2f | mean=%.2f%n",
                    scenario.id(), BOLD, scenario.name(), RST,
                    scenario.description(),
                    explain.indexUsed() ? GREEN : RED, explain.indexName(), RST, explain.winningPlanStage(),
                    explain.totalKeysExamined(), explain.totalDocsExamined(), explain.nReturned(),
                    stats.minMs(), stats.p50Ms(), stats.p90Ms(), stats.p95Ms(), stats.p99Ms(), stats.maxMs(), stats.meanMs()
                );
                reportDetails.add(detail);
            }

            System.out.println(BAR);
            System.out.println();
            System.out.printf("%s%sExecution Plan & Index Analysis Details:%s%n", BOLD, CYAN, RST);
            System.out.println(BAR);
            for (String detail : reportDetails) {
                System.out.println(detail);
            }
            System.out.println(DBAR);

        } catch (Exception e) {
            System.err.println("Execution failed: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
}

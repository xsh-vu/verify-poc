package com.ibm.verify.demo;

// NearestReads.java — Java conversion of nearest-reads.js
//
// Runs the same compound-index query under three read preferences and prints
// p50 / p95 latency. Criterion: nearest p50 ≤ primary when the client is near
// the read replica (Site B).
//
// Honest caveat: if the client is far from both regions the delta will be small —
// the mechanism is still correct, the measured difference just depends on location.
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.NearestReads
//   ITERATIONS=100 MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.NearestReads

import com.mongodb.ReadPreference;
import com.mongodb.client.*;
import com.mongodb.client.model.*;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.util.*;
import java.util.concurrent.TimeUnit;

public class NearestReads {

    static final String URI        = System.getenv("MONGODB_URI");
    static final int    ITERATIONS = Integer.parseInt(
        System.getenv().getOrDefault("ITERATIONS", "50"));

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST    = "[0m";
    static final String BOLD   = "[1m";
    static final String DIM    = "[2m";
    static final String GREEN  = "[32m";
    static final String YELLOW = "[33m";
    static final String CYAN   = "[36m";
    static final String DBAR   = BOLD + "═".repeat(52) + RST;
    static final String BAR    = DIM  + "─".repeat(52) + RST;

    // ── Query — exercises the compound extendedData (key,value) index ──────────
    static final Bson QUERY = Filters.elemMatch("extendedData",
        Filters.and(Filters.eq("key", "IS_FEDRAMP_TENANT"), Filters.eq("value", "true")));
    static final Bson PROJECTION = Projections.include("_id", "hostname");

    // ── Stats holder ───────────────────────────────────────────────────────────
    record Stats(long min, long p50, long p95, long max) {}

    static long percentile(List<Long> sorted, double p) {
        return sorted.get((int) Math.floor(sorted.size() * p));
    }

    static Stats timeReads(MongoCollection<Document> col, ReadPreference pref, int iterations) {
        List<Long> latencies = new ArrayList<>(iterations);
        for (int i = 0; i < iterations; i++) {
            long t0 = System.currentTimeMillis();
            // Force full result materialisation, matching the JS .toArray()
            try (MongoCursor<Document> cursor = col
                    .withReadPreference(pref)
                    .find(QUERY)
                    .projection(PROJECTION)
                    .iterator()) {
                while (cursor.hasNext()) cursor.next();
            }
            latencies.add(System.currentTimeMillis() - t0);
        }
        Collections.sort(latencies);
        return new Stats(
            latencies.get(0),
            percentile(latencies, 0.50),
            percentile(latencies, 0.95),
            latencies.get(latencies.size() - 1)
        );
    }

    static String row(String label, Stats s, boolean highlight) {
        String col = highlight ? GREEN + BOLD : "";
        return String.format("  %s%-36s%s  %s%4dms%s  %s%4dms  min %dms%s",
            col, label, RST, CYAN, s.p50(), RST, DIM, s.p95(), s.min(), RST);
    }

    public static void main(String[] args) {
        if (URI == null) { System.err.println("Set MONGODB_URI"); System.exit(1); }

        try (MongoClient client = MongoClients.create(URI)) {
            MongoCollection<Document> col = client
                .getDatabase("verify_demo")
                .getCollection("tenants");

            System.out.printf("%n%s%n", DBAR);
            System.out.printf("%s  nearest-reads%s  %d iterations per preference%n", BOLD, RST, ITERATIONS);
            System.out.printf("  %squery: extendedData $elemMatch IS_FEDRAMP_TENANT=true (IXSCAN)%s%n", DIM, RST);
            System.out.printf("%s%n%n", DBAR);

            // Warm-up — not measured
            System.out.printf("%s  warming up...%s%n", DIM, RST);
            timeReads(col, ReadPreference.primary(), 5);

            System.out.printf("  running %sprimary%s...%n", BOLD, RST);
            Stats primary = timeReads(col, ReadPreference.primary(), ITERATIONS);

            System.out.printf("  running %snearest%s...%n", BOLD, RST);
            Stats nearest = timeReads(col, ReadPreference.nearest(), ITERATIONS);

            System.out.printf("  running %snearest + maxStalenessSeconds:90%s...%n", BOLD, RST);
            Stats nearestStale = timeReads(col,
                ReadPreference.nearest(90L, TimeUnit.SECONDS), ITERATIONS);

            // ── Results table ─────────────────────────────────────────────────
            long bestP50   = Math.min(primary.p50(), Math.min(nearest.p50(), nearestStale.p50()));
            boolean criterion = nearest.p50() <= primary.p50();

            System.out.printf("%n%s%n", BAR);
            System.out.printf("  %-36s  %6s  %16s%n", "Read preference", "p50", "p95 / min");
            System.out.printf("%s%n", BAR);
            System.out.println(row("primary",                         primary,      primary.p50()      == bestP50));
            System.out.println(row("nearest",                         nearest,      nearest.p50()      == bestP50));
            System.out.println(row("nearest  maxStalenessSeconds:90", nearestStale, nearestStale.p50() == bestP50));
            System.out.printf("%s%n", BAR);

            System.out.printf("%n  Criterion: nearest p50 ≤ primary?  %s%n",
                criterion
                    ? GREEN + BOLD + "YES" + RST + " (" + (primary.p50() - nearest.p50()) + "ms faster)"
                    : YELLOW + "no" + RST + " — client may not be near Site B (see caveat below)");

            System.out.printf("%n%s  Caveats:%s%n", DIM, RST);
            System.out.printf("%s  · nearest reads the closest replica; may lag behind primary by up to maxStalenessSeconds%s%n", DIM, RST);
            System.out.printf("%s  · for strict auth reads use primary or a causally-consistent session%s%n", DIM, RST);
            System.out.printf("%s  · latency delta depends on client location vs. node locations%s%n", DIM, RST);
            System.out.printf("%s  · if client is far from both regions, nearest ≈ primary (mechanism still correct)%s%n", DIM, RST);
            System.out.println();
        }
    }
}

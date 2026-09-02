package com.ibm.verify.demo;

// DownloadBenchmark.java
//
// Downloads every document from verify-demo.tenants (expected ~20 K docs),
// serialises each one to its JSON representation, and packs them all into a
// single in-memory ZIP archive — then repeats that cycle a configurable number
// of times and prints per-run and aggregate timing statistics.
//
// This measures: MongoDB round-trip + driver deserialisation +
//                JSON serialisation + ZIP compression — end to end.
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.DownloadBenchmark
//
// Optional env vars:
//   RUNS      — number of full download+zip cycles  (default: 5)
//   DB_NAME   — MongoDB database name               (default: verify-demo)
//   COLL_NAME — collection name                     (default: tenants)

import com.mongodb.client.*;
import org.bson.Document;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.zip.*;

public class DownloadBenchmark {

    static final String URI       = System.getenv("MONGODB_URI");
    static final int    RUNS      = Integer.parseInt(System.getenv().getOrDefault("RUNS",      "5"));
    static final String DB_NAME   = System.getenv().getOrDefault("DB_NAME",   "verify-demo");
    static final String COLL_NAME = System.getenv().getOrDefault("COLL_NAME", "tenants");

    // ── ANSI colours ─────────────────────────────────────────────────────────
    static final String RST   = "\u001B[0m";
    static final String BOLD  = "\u001B[1m";
    static final String DIM   = "\u001B[2m";
    static final String GREEN = "\u001B[32m";
    static final String CYAN  = "\u001B[36m";
    static final String BAR   = DIM + "─".repeat(60) + RST;
    static final String DBAR  = BOLD + "═".repeat(60) + RST;

    // ── One full download + zip cycle ─────────────────────────────────────────
    // Returns: long[3] = { fetchMs, zipMs, totalMs }
    static long[] runCycle(MongoCollection<Document> col, int runNo) throws IOException {

        // ── Phase 1: download all documents ──────────────────────────────────
        List<String> jsonDocs = new ArrayList<>(20_000);
        long fetchStart = System.currentTimeMillis();
        try (MongoCursor<Document> cursor = col.find().iterator()) {
            while (cursor.hasNext()) {
                jsonDocs.add(cursor.next().toJson());
            }
        }
        long fetchMs = System.currentTimeMillis() - fetchStart;

        // ── Phase 2: pack into an in-memory ZIP ───────────────────────────────
        // One JSON file per document: tenants/0000000.json … tenants/NNNNNNN.json
        long zipStart = System.currentTimeMillis();
        ByteArrayOutputStream baos = new ByteArrayOutputStream(64 * 1024 * 1024); // 64 MB hint
        try (ZipOutputStream zos = new ZipOutputStream(baos, StandardCharsets.UTF_8)) {
            zos.setLevel(Deflater.BEST_SPEED);   // speed over compression ratio for the POC
            for (int i = 0; i < jsonDocs.size(); i++) {
                ZipEntry entry = new ZipEntry(String.format("tenants/%07d.json", i));
                zos.putNextEntry(entry);
                zos.write(jsonDocs.get(i).getBytes(StandardCharsets.UTF_8));
                zos.closeEntry();
            }
        }
        long zipMs = System.currentTimeMillis() - zipStart;

        long totalMs = fetchMs + zipMs;
        int  docCount = jsonDocs.size();
        long zipBytes = baos.size();

        System.out.printf("  Run %d/%d  docs=%-6d  fetch=%s%dms%s  zip=%s%dms%s  total=%s%s%dms%s  zip=%.1f MB%n",
            runNo, RUNS,
            docCount,
            CYAN, fetchMs, RST,
            DIM,  zipMs,   RST,
            BOLD, GREEN, totalMs, RST,
            zipBytes / (1024.0 * 1024.0));

        return new long[]{ fetchMs, zipMs, totalMs };
    }

    // ── Percentile helper (sorted input) ─────────────────────────────────────
    static long pct(long[] sorted, double p) {
        return sorted[(int) Math.floor((sorted.length - 1) * p)];
    }

    // ═════════════════════════════════════════════════════════════════════════
    public static void main(String[] args) {
        if (URI == null) {
            System.err.println("ERROR: MONGODB_URI is not set.");
            System.exit(1);
        }

        System.out.printf("%n%s%n", DBAR);
        System.out.printf("%s  DownloadBenchmark%s  db=%s  coll=%s  runs=%d%n",
            BOLD, RST, DB_NAME, COLL_NAME, RUNS);
        System.out.printf("%s%n%n", DBAR);

        try (MongoClient client = MongoClients.create(URI)) {
            MongoCollection<Document> col = client
                .getDatabase(DB_NAME)
                .getCollection(COLL_NAME);

            // ── Warm-up (not measured) ─────────────────────────────────────
            System.out.printf("%s  Warm-up run (not measured)...%s%n", DIM, RST);
            try (MongoCursor<Document> cursor = col.find().limit(100).iterator()) {
                while (cursor.hasNext()) cursor.next();
            }
            System.out.println();

            // ── Measured runs ──────────────────────────────────────────────
            long[] fetchTimes = new long[RUNS];
            long[] zipTimes   = new long[RUNS];
            long[] totalTimes = new long[RUNS];

            for (int r = 0; r < RUNS; r++) {
                long[] t = runCycle(col, r + 1);
                fetchTimes[r] = t[0];
                zipTimes[r]   = t[1];
                totalTimes[r] = t[2];
            }

            // ── Summary ────────────────────────────────────────────────────
            Arrays.sort(fetchTimes);
            Arrays.sort(zipTimes);
            Arrays.sort(totalTimes);

            long avgFetch = (long) Arrays.stream(fetchTimes).average().orElse(0);
            long avgZip   = (long) Arrays.stream(zipTimes).average().orElse(0);
            long avgTotal = (long) Arrays.stream(totalTimes).average().orElse(0);

            System.out.println();
            System.out.printf("%s%n", BAR);
            System.out.printf("  %-14s  %8s  %8s  %8s  %8s%n",
                "Phase", "avg", "min", "p50", "max");
            System.out.printf("%s%n", BAR);
            System.out.printf("  %-14s  %7dms  %7dms  %7dms  %7dms%n",
                "fetch",
                avgFetch,
                fetchTimes[0],
                pct(fetchTimes, 0.50),
                fetchTimes[fetchTimes.length - 1]);
            System.out.printf("  %-14s  %7dms  %7dms  %7dms  %7dms%n",
                "zip",
                avgZip,
                zipTimes[0],
                pct(zipTimes, 0.50),
                zipTimes[zipTimes.length - 1]);
            System.out.printf("%s%n", BAR);
            System.out.printf("  %s%-14s  %7dms  %7dms  %7dms  %7dms%s%n",
                BOLD + GREEN,
                "total",
                avgTotal,
                totalTimes[0],
                pct(totalTimes, 0.50),
                totalTimes[totalTimes.length - 1],
                RST);
            System.out.printf("%s%n%n", BAR);

        } catch (IOException e) {
            System.err.println("ERROR during benchmark: " + e.getMessage());
            System.exit(2);
        }
    }
}

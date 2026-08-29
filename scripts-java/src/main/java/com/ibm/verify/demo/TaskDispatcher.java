package com.ibm.verify.demo;

// TaskDispatcher — MongoDB change-stream consumer-group POC
//
// Validates:
//   1. One job in jobQueue is processed by exactly ONE agent instance.
//   2. Agents can be added/removed at runtime with no configuration changes.
//
// ── Quickstart ────────────────────────────────────────────────────────────────
//   1. Edit  scripts-java/.env  (copy from .env.example if missing)
//   2. Set   MONGODB_URI in .env
//   3. Run   scripts-java/run-dispatcher.sh
//
// ── Build manually (only needed once, or after code changes) ─────────────────
//   cd scripts-java && mvn package
//   # run-dispatcher.sh does this automatically when the JAR is missing
//
// ── Run manually (without the shell script) ──────────────────────────────────
//   MONGODB_URI="$CONN" java -cp target/verify-demo.jar com.ibm.verify.demo.TaskDispatcher
//
// ── Config file ───────────────────────────────────────────────────────────────
//   scripts-java/.env          ← edit this (git-ignored, safe for credentials)
//   scripts-java/.env.example  ← committed template
//
// ── Environment variables ─────────────────────────────────────────────────────
//   MONGODB_URI            required   MongoDB connection string
//   MONGO_DB               verify_demo  Database name
//   INITIAL_AGENTS         3          Agent threads to start at launch
//   AGENT_START_DELAY_MS   5000       Grace period before agents start (lets you see PENDING docs in Atlas)
//   PRODUCE_INTERVAL_MS    2000       How often producer inserts a new job (ms)
//   WORK_MIN_MS            1000       Min simulated work duration (ms)
//   WORK_MAX_MS            5000       Max simulated work duration (ms)
//   FAIL_RATE              0.1        Probability a job is marked FAILED (0.0–1.0)
//   HTTP_PORT              8080       Control HTTP server port
//   REPORT_INTERVAL_SECS   10         Console summary print interval (seconds)
//   SEED_BATCH             10         Initial PENDING jobs on first startup
//
// ── Runtime control (curl) ────────────────────────────────────────────────────
//   curl -X POST   http://localhost:8080/agents/add         # add an agent
//   curl -X DELETE http://localhost:8080/agents/agent-2     # remove agent-2
//   curl           http://localhost:8080/agents             # list live agents
//   curl           http://localhost:8080/report             # observability JSON

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.time.LocalTime;

public class TaskDispatcher {

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST    = "\u001B[0m";
    static final String BOLD   = "\u001B[1m";
    static final String DIM    = "\u001B[2m";
    static final String GREEN  = "\u001B[32m";
    static final String CYAN   = "\u001B[36m";
    static final String YELLOW = "\u001B[33m";
    static final String DBAR   = BOLD + "═".repeat(58) + RST;

    // ── Config from env ───────────────────────────────────────────────────────
    static final String URI            = System.getenv("MONGODB_URI");
    static final String DB_NAME        = envStr("MONGO_DB",           "verify_demo");
    static final int    INITIAL_AGENTS      = intEnv("INITIAL_AGENTS",      3);
    static final long   AGENT_START_DELAY_MS= longEnv("AGENT_START_DELAY_MS", 5_000);
    static final int    SEED_BATCH          = intEnv("SEED_BATCH",           10);
    static final int    HTTP_PORT           = intEnv("HTTP_PORT",            8080);

    static String envStr(String k, String def)  { String v = System.getenv(k); return v != null ? v : def; }
    static int    intEnv(String k, int    def)  { String v = System.getenv(k); return v != null ? Integer.parseInt(v) : def; }
    static long   longEnv(String k, long   def) { String v = System.getenv(k); return v != null ? Long.parseLong(v)  : def; }

    // ── ts helper ─────────────────────────────────────────────────────────────
    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }

    // ─────────────────────────────────────────────────────────────────────────
    public static void main(String[] args) throws Exception {

        if (URI == null || URI.isBlank()) {
            System.err.println("ERROR: MONGODB_URI environment variable is required.");
            System.exit(1);
        }

        // ── Connect ───────────────────────────────────────────────────────────
        MongoClient              client   = MongoClients.create(URI);
        MongoDatabase            db       = client.getDatabase(DB_NAME);
        MongoCollection<Document> jobQueue = db.getCollection("jobQueue");

        // ── Seed if empty ─────────────────────────────────────────────────────
        JobSeeder seeder = new JobSeeder(jobQueue, SEED_BATCH);
        seeder.run();

        // Confirm write to MongoDB — counters printed before agents start
        long pendingCount = jobQueue.countDocuments(
                com.mongodb.client.model.Filters.eq("status", "PENDING"));
        long totalCount   = jobQueue.countDocuments();
        System.out.println(ts() + " " + GREEN
                + "[main] jobQueue confirmed: " + totalCount + " total, "
                + pendingCount + " PENDING" + RST);

        // ── Observability ─────────────────────────────────────────────────────
        ObservabilityStore store    = new ObservabilityStore();
        ReporterThread     reporter = new ReporterThread(store);
        Thread             repThread = new Thread(reporter, "reporter");
        repThread.setDaemon(true);

        // ── Registry ──────────────────────────────────────────────────────────
        AgentRegistry registry = new AgentRegistry(jobQueue, store);

        // ── Producer ──────────────────────────────────────────────────────────
        JobProducer producer   = new JobProducer(jobQueue);
        Thread      prodThread = new Thread(producer, "producer");
        prodThread.setDaemon(true);

        // ── HTTP server ───────────────────────────────────────────────────────
        EmbeddedHttpServer httpServer = new EmbeddedHttpServer(registry, store);

        // ── Startup banner ────────────────────────────────────────────────────
        printBanner();

        // ── Start components (order matters for clean output) ─────────────────
        repThread.start();
        prodThread.start();
        httpServer.start();

        // Grace delay — gives you a window to observe PENDING docs in Atlas
        // before agents start consuming them. Controlled by AGENT_START_DELAY_MS.
        if (AGENT_START_DELAY_MS > 0) {
            System.out.println(ts() + " " + YELLOW
                    + "[main] waiting " + AGENT_START_DELAY_MS + "ms before starting agents"
                    + " — check Atlas now to see PENDING docs" + RST);
            Thread.sleep(AGENT_START_DELAY_MS);
        }

        // Register initial agents
        System.out.println(ts() + " " + DIM
                + "[main] starting " + INITIAL_AGENTS + " initial agents..." + RST);
        for (int i = 0; i < INITIAL_AGENTS; i++) {
            registry.register();
        }

        System.out.println(ts() + " " + GREEN + BOLD
                + "[main] system ready — Ctrl+C to stop" + RST);
        System.out.println(DBAR);

        // ── Shutdown hook — called on Ctrl+C ─────────────────────────────────
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n" + ts() + " " + YELLOW
                    + "[main] shutdown signal received..." + RST);
            httpServer.stop();
            registry.shutdownAll();
            reporter.shutdown();
            producer.shutdown();
            client.close();
            System.out.println(ts() + " " + DIM + "[main] goodbye" + RST);
        }, "shutdown-hook"));

        // ── Block main thread forever (daemon threads keep the JVM alive) ─────
        Thread.currentThread().join();
    }

    // ── Startup banner ────────────────────────────────────────────────────────
    private static void printBanner() {
        System.out.println("\n" + DBAR);
        System.out.println(BOLD + "  Task Dispatcher POC — MongoDB Consumer-Group Demo" + RST);
        System.out.println(DBAR);
        System.out.println(String.format("  %-26s %s", DIM + "database"    + RST, CYAN + DB_NAME                             + RST));
        System.out.println(String.format("  %-26s %s", DIM + "initial agents"  + RST, CYAN + INITIAL_AGENTS                  + RST));
        System.out.println(String.format("  %-26s %s", DIM + "produce interval" + RST, CYAN + JobProducer.PRODUCE_INTERVAL_MS + "ms" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "work range"   + RST, CYAN + AgentWorker.WORK_MIN_MS + "–" + AgentWorker.WORK_MAX_MS + "ms" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "fail rate"    + RST, CYAN + AgentWorker.FAIL_RATE   + RST));
        System.out.println(String.format("  %-26s %s", DIM + "report interval" + RST, CYAN + ReporterThread.REPORT_INTERVAL_MS / 1_000 + "s" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "http port"    + RST, CYAN + ":" + HTTP_PORT         + RST));
        System.out.println(DBAR);
        System.out.println(BOLD + "  curl commands:" + RST);
        System.out.println(DIM  + "  POST   http://localhost:" + HTTP_PORT + "/agents/add" + RST);
        System.out.println(DIM  + "  DELETE http://localhost:" + HTTP_PORT + "/agents/{id}" + RST);
        System.out.println(DIM  + "  GET    http://localhost:" + HTTP_PORT + "/agents" + RST);
        System.out.println(DIM  + "  GET    http://localhost:" + HTTP_PORT + "/report" + RST);
        System.out.println(DBAR + "\n");
    }
}

package com.ibm.verify.demo;

// TaskDispatcher — MongoDB change-stream consumer-group POC
//
// Validates:
//   1. One job in jobQueue is processed by exactly ONE agent instance.
//   2. Agents can be added/removed at runtime with no configuration changes.
//
// ── Build (unchanged from existing project) ───────────────────────────────────
//   cd scripts-java && mvn package
//
// ── Run ───────────────────────────────────────────────────────────────────────
//   MONGODB_URI="$CONN" java -cp target/verify-demo.jar com.ibm.verify.demo.TaskDispatcher
//
// ── Environment variables ─────────────────────────────────────────────────────
//   MONGODB_URI            required   MongoDB connection string
//   MONGO_DB               verify-demo  Database name
//   INITIAL_AGENTS         3          Agent threads to start at launch
//   PRODUCE_INTERVAL_MS    2000       How often producer inserts a new job (ms)
//   WORK_MIN_MS            1000       Min simulated work duration (ms)
//   WORK_MAX_MS            5000       Max simulated work duration (ms)
//   FAIL_RATE              0.1        Probability a job is marked FAILED (0.0–1.0)
//   HTTP_PORT              8080       Control HTTP server port
//   REPORT_INTERVAL_SECS   10         Console summary print interval (seconds)
//
// ── Runtime control (curl) ────────────────────────────────────────────────────
//   curl -X POST   http://localhost:8080/agents/add         # add an agent
//   curl -X DELETE http://localhost:8080/agents/agent-2     # remove agent-2
//   curl           http://localhost:8080/agents             # list live agents
//   curl           http://localhost:8080/report             # observability JSON
//
// ── Example with overrides ────────────────────────────────────────────────────
//   MONGODB_URI="$CONN" INITIAL_AGENTS=5 FAIL_RATE=0.2 REPORT_INTERVAL_SECS=5 \
//     java -cp target/verify-demo.jar com.ibm.verify.demo.TaskDispatcher

import com.ibm.verify.session.SessionHeartbeat;
import com.ibm.verify.session.SessionListener;
import com.ibm.verify.session.SessionMonitor;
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
    static final String DB_NAME        = envStr("MONGO_DB",           "verify-demo");
    static final int    INITIAL_AGENTS = intEnv("INITIAL_AGENTS",     3);
    static final int    SEED_BATCH     = intEnv("SEED_BATCH",         10);
    static final int    HTTP_PORT      = intEnv("HTTP_PORT",          8080);
    static final String AGENT_TYPE     = envStr("AGENT_TYPE",         "ENVOPS");
    static final String SITE           = envStr("SITE",              "site-a");

    static String envStr(String k, String def) { String v = System.getenv(k); return v != null ? v : def; }
    static int    intEnv(String k, int    def) { String v = System.getenv(k); return v != null ? Integer.parseInt(v) : def; }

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
        MongoCollection<Document> sessions = db.getCollection("agentSessions");

        // ── Seed if empty ─────────────────────────────────────────────────────
        JobSeeder seeder = new JobSeeder(jobQueue, sessions, SEED_BATCH);
        seeder.run();

        // ── Observability ─────────────────────────────────────────────────────
        ObservabilityStore store    = new ObservabilityStore();
        ReporterThread     reporter = new ReporterThread(store);
        Thread             repThread = new Thread(reporter, "reporter");
        repThread.setDaemon(true);

        // ── Registry ──────────────────────────────────────────────────────────
        AgentRegistry registry = new AgentRegistry(jobQueue, sessions, store, AGENT_TYPE, SITE);

        // ── Crash detection (ZooKeeper session-expiry equivalent) ─────────────
        // SessionMonitor detects a lost session; this listener is the follow-up
        // action. Replace the body with the customer's recovery logic.
        SessionListener onOffline = ev -> {
            System.out.println(ts() + " " + YELLOW + BOLD + "[recovery] " + RST + YELLOW
                    + ev.agentId + " (" + ev.agentType + " @ " + ev.site + ") went OFFLINE"
                    + DIM + "  — no heartbeat for " + ev.millisSinceHeartbeat + "ms" + RST);
            store.recordLifecycle(ev.agentId, "OFFLINE");

            if (ev.allInstancesDown()) {
                System.out.println(ts() + " " + YELLOW + BOLD
                        + "[recovery] ALL " + ev.agentType + " instances are DOWN at " + ev.site + RST);
                // ───────────────────────────────────────────────────────────────
                //  >>> CUSTOMER FOLLOW-UP ACTION GOES HERE <<<
                //  e.g. fail this agent-type's work over to another site/region
                //  (assumes jobs carry `targetType` and `site` fields):
                //
                //  long moved = jobQueue.updateMany(
                //      Filters.and(Filters.eq("targetType", ev.agentType),
                //                  Filters.eq("site", ev.site),
                //                  Filters.in("status", "PENDING", "PROCESSING")),
                //      Updates.combine(Updates.set("site", FAILOVER_SITE),
                //                      Updates.set("status", "PENDING"),
                //                      Updates.unset("claimedBy")));
                //  ...or page on-call, flip a routing flag, etc.
                // ───────────────────────────────────────────────────────────────
            }
        };
        SessionMonitor monitor   = new SessionMonitor(sessions, onOffline);
        Thread         monThread = new Thread(monitor, "session-monitor");
        monThread.setDaemon(true);

        // ── Producer ──────────────────────────────────────────────────────────
        JobProducer producer   = new JobProducer(jobQueue);
        Thread      prodThread = new Thread(producer, "producer");
        prodThread.setDaemon(true);

        // ── HTTP server ───────────────────────────────────────────────────────
        EmbeddedHttpServer httpServer = new EmbeddedHttpServer(registry, store, sessions);

        // ── Startup banner ────────────────────────────────────────────────────
        printBanner();

        // ── Start components (order matters for clean output) ─────────────────
        repThread.start();
        prodThread.start();
        monThread.start();
        httpServer.start();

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
            monitor.shutdown();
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
        System.out.println(String.format("  %-26s %s", DIM + "agent type / site" + RST, CYAN + AGENT_TYPE + " / " + SITE     + RST));
        System.out.println(String.format("  %-26s %s", DIM + "heartbeat interval" + RST, CYAN + SessionHeartbeat.DEFAULT_HEARTBEAT_INTERVAL_MS + "ms" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "session lease"   + RST, CYAN + SessionMonitor.DEFAULT_LEASE_MS + "ms" + DIM + "  (ttl backstop " + SessionHeartbeat.DEFAULT_SESSION_TTL_MS + "ms)" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "produce interval" + RST, CYAN + JobProducer.PRODUCE_INTERVAL_MS + "ms" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "work range"   + RST, CYAN + AgentWorker.WORK_MIN_MS + "–" + AgentWorker.WORK_MAX_MS + "ms" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "fail rate"    + RST, CYAN + AgentWorker.FAIL_RATE   + RST));
        System.out.println(String.format("  %-26s %s", DIM + "report interval" + RST, CYAN + ReporterThread.REPORT_INTERVAL_MS / 1_000 + "s" + RST));
        System.out.println(String.format("  %-26s %s", DIM + "http port"    + RST, CYAN + ":" + HTTP_PORT         + RST));
        System.out.println(DBAR);
        System.out.println(BOLD + "  curl commands:" + RST);
        System.out.println(DIM  + "  POST   http://localhost:" + HTTP_PORT + "/agents/add" + RST);
        System.out.println(DIM  + "  DELETE http://localhost:" + HTTP_PORT + "/agents/{id}     (graceful)" + RST);
        System.out.println(DIM  + "  POST   http://localhost:" + HTTP_PORT + "/agents/{id}/kill  (simulate crash)" + RST);
        System.out.println(DIM  + "  GET    http://localhost:" + HTTP_PORT + "/agents" + RST);
        System.out.println(DIM  + "  GET    http://localhost:" + HTTP_PORT + "/sessions" + RST);
        System.out.println(DIM  + "  GET    http://localhost:" + HTTP_PORT + "/report" + RST);
        System.out.println(DBAR + "\n");
    }
}

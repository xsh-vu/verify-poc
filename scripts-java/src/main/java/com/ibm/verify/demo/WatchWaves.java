package com.ibm.verify.demo;

// watch-waves — Java conversion of watch-waves.js
//
// Happy path:
//   MONGODB_URI="$CONN" java -jar watch-waves.jar
//
// AUTHZ failure + rollback:
//   MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ java -jar watch-waves.jar
//
// Abort proof:
//   MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ ABORT_ROLLBACK=1 java -jar watch-waves.jar
//
// Key difference from Node.js: Java's sync driver blocks on the change stream cursor,
// so we run it on a dedicated thread and dispatch each event to a thread pool —
// equivalent to stream.on('change', event => pool.submit(() -> handle(event))).

import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.client.model.*;
import com.mongodb.client.model.changestream.*;
import org.bson.*;
import org.bson.conversions.Bson;

import java.time.LocalTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.*;

public class WatchWaves {

    // ── Config ────────────────────────────────────────────────────────────────
    static final String  URI          = System.getenv("MONGODB_URI");
    static final String  FAIL_AGENT   = System.getenv("FAIL_AGENT");
    static final boolean ABORT_ROLLBACK = "1".equals(System.getenv("ABORT_ROLLBACK"));
    static final String  OP_ID        = "op-demo-001";

    // ── Status codes (match data model) ──────────────────────────────────────
    static final int S_UNKNOWN     = 0;
    static final int S_COMPLETE    = 1;
    static final int S_OPERATIONAL = 2;
    static final int S_STARTED     = 3;
    static final int S_FAILED      = -1;

    // ── Wave topology — real agent names, 3/2/1 per spec ─────────────────────
    static final List<List<String>> WAVES = List.of(
        List.of("CLOUDTA", "DPCM", "ENVOPS"),
        List.of("ATTRSVC", "AUTHZ"),
        List.of("APISEC")
    );

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST    = "[0m";
    static final String BOLD   = "[1m";
    static final String DIM    = "[2m";
    static final String GREEN  = "[32m";
    static final String RED    = "[31m";
    static final String YELLOW = "[33m";
    static final String CYAN   = "[36m";
    static final String BAR    = DIM + "─".repeat(52) + RST;
    static final String DBAR   = BOLD + "═".repeat(52) + RST;

    // ── Shared state ──────────────────────────────────────────────────────────
    // synchronizedList because handleChange runs on pool threads concurrently
    static final List<Map<String, Object>> completedWaves =
        Collections.synchronizedList(new ArrayList<>());
    static final List<CompletableFuture<Void>> agentFutures =
        Collections.synchronizedList(new ArrayList<>());

    static final CountDownLatch    done = new CountDownLatch(1);
    static final ExecutorService   pool = Executors.newCachedThreadPool();

    static MongoClient                   client;
    static MongoCollection<Document>     tasks;
    static MongoCollection<Document>     operations;

    // ── Helpers ───────────────────────────────────────────────────────────────
    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    // ── Agent simulator ───────────────────────────────────────────────────────
    // Mirrors simulateAgent() in watch-waves.js.
    // Runs on the shared thread pool — fire-and-forget from the orchestrator.
    static CompletableFuture<Void> simulateAgent(String agent, int wave, long delayMs) {
        return CompletableFuture.runAsync(() -> {
            sleep(delayMs);
            boolean fail = agent.equals(FAIL_AGENT);

            tasks.updateOne(
                Filters.and(
                    Filters.eq("operationId", OP_ID),
                    Filters.eq("wave", wave),
                    Filters.eq("owner", agent)
                ),
                Updates.combine(
                    Updates.set("statusCode", S_STARTED),
                    Updates.set("agentStartTime", System.currentTimeMillis())
                )
            );
            System.out.printf("  %s  %s        %s → STARTED%s%n", ts(), DIM, agent, RST);
            sleep(2000);

            if (fail) {
                tasks.updateOne(
                    Filters.and(
                        Filters.eq("operationId", OP_ID),
                        Filters.eq("wave", wave),
                        Filters.eq("owner", agent)
                    ),
                    Updates.combine(
                        Updates.set("statusCode", S_FAILED),
                        Updates.set("agentEndTime", System.currentTimeMillis()),
                        Updates.set("message", agent + " error")
                    )
                );
                System.out.printf("  %s  %s✗%s %sstream:tasks%s      %s%s → FAILED%s%n",
                    ts(), RED, RST, BOLD, RST, RED, agent, RST);
            } else {
                tasks.updateOne(
                    Filters.and(
                        Filters.eq("operationId", OP_ID),
                        Filters.eq("wave", wave),
                        Filters.eq("owner", agent)
                    ),
                    Updates.set("statusCode", S_OPERATIONAL)
                );
                System.out.printf("  %s  %s        %s → OPERATIONAL%s%n", ts(), DIM, agent, RST);
                sleep(2000);
                tasks.updateOne(
                    Filters.and(
                        Filters.eq("operationId", OP_ID),
                        Filters.eq("wave", wave),
                        Filters.eq("owner", agent)
                    ),
                    Updates.combine(
                        Updates.set("statusCode", S_COMPLETE),
                        Updates.set("agentEndTime", System.currentTimeMillis())
                    )
                );
                System.out.printf("  %s  %s✓%s %sstream:tasks%s      %s%s → COMPLETE%s%n",
                    ts(), GREEN, RST, BOLD, RST, GREEN, agent, RST);
            }
        }, pool);
    }

    // ── Wave dispatch (transaction) ───────────────────────────────────────────
    // Inserts all tasks for a wave atomically — all-or-nothing.
    static void dispatchWave(int waveNumber) {
        List<String> agents = WAVES.get(waveNumber - 1);
        long now = System.currentTimeMillis();

        try (ClientSession session = client.startSession()) {
            session.withTransaction(() -> {
                List<Document> docs = agents.stream().map(agent -> new Document()
                    .append("operationId",    OP_ID)
                    .append("operation",      "create")
                    .append("wave",           waveNumber)
                    .append("owner",          agent)
                    .append("statusCode",     S_UNKNOWN)
                    .append("message",        null)
                    .append("failedOperation",null)
                    .append("failingAgent",   null)
                    .append("taskCreateTime", now)
                    .append("agentStartTime", 0L)
                    .append("agentEndTime",   0L)
                ).collect(Collectors.toList());

                tasks.insertMany(session, docs, new InsertManyOptions().ordered(false));
                return null;
            });
        }

        System.out.printf("%n%s%s▶ WAVE %d%s  %s[%s]  — dispatched atomically (tx)%s%n",
            YELLOW, BOLD, waveNumber, RST, DIM, String.join(", ", agents), RST);
    }

    // ── Rollback (transaction) ────────────────────────────────────────────────
    // Rollback tasks + waveState flip in one transaction.
    // With ABORT_ROLLBACK, tx is aborted mid-way to prove atomicity.
    static void performRollback(String failingAgent, List<Map<String, Object>> wavesToRollback) {
        long now = System.currentTimeMillis();

        // Build rollback docs in reverse wave order
        List<Document> rollbackDocs = new ArrayList<>();
        List<Map<String, Object>> reversed = new ArrayList<>(wavesToRollback);
        Collections.reverse(reversed);

        for (Map<String, Object> entry : reversed) {
            int waveNum = (int) entry.get("wave");
            @SuppressWarnings("unchecked")
            List<String> agents = (List<String>) entry.get("agents");
            for (String agent : agents) {
                rollbackDocs.add(new Document()
                    .append("operationId",    OP_ID)
                    .append("operation",      "rollback")
                    .append("wave",           waveNum)
                    .append("owner",          agent)
                    .append("statusCode",     S_UNKNOWN)
                    .append("message",        null)
                    .append("failedOperation",null)
                    .append("failingAgent",   failingAgent)
                    .append("taskCreateTime", now)
                    .append("agentStartTime", 0L)
                    .append("agentEndTime",   0L)
                );
            }
        }

        // Print transaction boundary
        String TL = DIM + "│" + RST;
        System.out.printf("%n  %s┌─ TRANSACTION OPEN %s%s%n", BOLD, "─".repeat(32), RST);
        System.out.printf("  %s  %srollback tasks — reverse wave order:%s%n", TL, DIM, RST);
        for (Document t : rollbackDocs) {
            System.out.printf("  %s    %swave %d%s  →  %s%-8s%s  %soperation:rollback  failingAgent:%s%s%n",
                TL, RED, t.getInteger("wave"), RST, BOLD, t.getString("owner"), RST,
                DIM, failingAgent, RST);
        }
        System.out.printf("  %s  %soperations  →  waveState: rolled_back%s%n", TL, DIM, RST);

        if (ABORT_ROLLBACK) {
            try (ClientSession session = client.startSession()) {
                session.startTransaction();
                if (!rollbackDocs.isEmpty()) {
                    tasks.insertMany(session, rollbackDocs, new InsertManyOptions().ordered(false));
                }
                session.abortTransaction();
            }
            System.out.printf("  %s└─ TRANSACTION ABORTED %s%s%n%n", BOLD, "─".repeat(29), RST);
            return;
        }

        try (ClientSession session = client.startSession()) {
            session.withTransaction(() -> {
                if (!rollbackDocs.isEmpty()) {
                    tasks.insertMany(session, rollbackDocs, new InsertManyOptions().ordered(false));
                }
                operations.updateOne(session,
                    Filters.eq("_id", OP_ID),
                    Updates.combine(
                        Updates.set("waveState", "rolled_back"),
                        Updates.currentDate("updatedAt")
                    )
                );
                return null;
            });
        }

        System.out.printf("  %s└─ TRANSACTION COMMIT %s%s%n%n", BOLD, "─".repeat(30), RST);

        // Verification — prove the writes landed
        long rollbackCount = tasks.countDocuments(Filters.and(
            Filters.eq("operationId", OP_ID), Filters.eq("operation", "rollback")));
        long createCount = tasks.countDocuments(Filters.and(
            Filters.eq("operationId", OP_ID), Filters.eq("operation", "create")));
        Document op = operations.find(Filters.eq("_id", OP_ID)).first();

        System.out.printf("  %sVerification:%s%n", BOLD, RST);
        System.out.printf("    %sdb.tasks.countDocuments({ operationId: \"%s\", operation: \"rollback\" })%s%n", DIM, OP_ID, RST);
        System.out.printf("      → %s%s%d%s  %s(expect %d)%s%n", GREEN, BOLD, rollbackCount, RST, DIM, rollbackDocs.size(), RST);
        System.out.printf("    %sdb.tasks.countDocuments({ operationId: \"%s\", operation: \"create\" })%s%n", DIM, OP_ID, RST);
        System.out.printf("      → %s%s%d%s  %s(original tasks preserved)%s%n", GREEN, BOLD, createCount, RST, DIM, RST);
        System.out.printf("    %sdb.operations.findOne({ _id: \"%s\" }).waveState%s%n", DIM, OP_ID, RST);
        System.out.printf("      → %s%s%s%s  %s(expect rolled_back)%s%n",
            GREEN, BOLD, op != null ? op.getString("waveState") : "null", RST, DIM, RST);
    }

    // ── Change event handler ──────────────────────────────────────────────────
    // Called from pool threads — never blocks the stream iterator thread.
    // Mirrors handleChange() in watch-waves.js.
    static void handleChange(ChangeStreamDocument<Document> event) {
        Document doc = event.getFullDocument();
        if (doc == null || !OP_ID.equals(doc.getString("operationId"))) return;

        // Read the actual updated statusCode from the diff, not the lookup
        BsonDocument updatedFields = event.getUpdateDescription() != null
            ? event.getUpdateDescription().getUpdatedFields() : null;
        if (updatedFields == null || !updatedFields.containsKey("statusCode")) return;

        int updatedStatus = updatedFields.getInt32("statusCode").getValue();
        if (updatedStatus != S_COMPLETE && updatedStatus != S_FAILED) return;

        String agent = doc.getString("owner");
        int    wave  = doc.getInteger("wave");

        // ── Failure path ──────────────────────────────────────────────────
        if (updatedStatus == S_FAILED) {
            System.out.printf("%n  Failure: %s wave %d — initiating rollback%n", agent, wave);

            Document op = operations.find(Filters.eq("_id", OP_ID)).first();
            List<String> partialAgents = op != null
                ? op.getList("completedAgents", String.class)
                : Collections.emptyList();

            List<Map<String, Object>> wavesToRollback = new ArrayList<>(completedWaves);
            if (partialAgents != null && !partialAgents.isEmpty()) {
                Map<String, Object> partialWave = new HashMap<>();
                partialWave.put("wave", op.getInteger("currentWave"));
                partialWave.put("agents", new ArrayList<>(partialAgents));
                wavesToRollback.add(partialWave);
            }

            performRollback(agent, wavesToRollback);
            done.countDown();
            return;
        }

        // ── Happy path ────────────────────────────────────────────────────
        operations.updateOne(
            Filters.eq("_id", OP_ID),
            Updates.addToSet("completedAgents", agent)
        );

        Document op = operations.find(Filters.eq("_id", OP_ID)).first();
        if (op == null) return;

        int          currentWave    = op.getInteger("currentWave");
        int          totalWaves     = op.getInteger("totalWaves");
        List<String> waveAgents     = WAVES.get(currentWave - 1);
        List<String> completedAgents = op.getList("completedAgents", String.class);

        if (completedAgents == null || !completedAgents.containsAll(waveAgents)) return;

        // Final wave complete
        if (currentWave == totalWaves) {
            operations.findOneAndUpdate(
                Filters.and(Filters.eq("_id", OP_ID), Filters.eq("currentWave", currentWave)),
                Updates.combine(
                    Updates.set("waveState", "complete"),
                    Updates.currentDate("updatedAt")
                )
            );
            System.out.printf("%n%s%n%s%sAll %d waves complete.%s  waveState → complete%n%s%n",
                DBAR, GREEN, BOLD, totalWaves, RST, DBAR);
            done.countDown();
            return;
        }

        // CAS advance — only one concurrent handler wins
        int      nextWave = currentWave + 1;
        Document advanced = operations.findOneAndUpdate(
            Filters.and(
                Filters.eq("_id", OP_ID),
                Filters.eq("currentWave", currentWave)
            ),
            Updates.combine(
                Updates.set("completedAgents", new ArrayList<>()),
                Updates.currentDate("updatedAt"),
                Updates.inc("currentWave", 1)
            ),
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
        );
        if (advanced == null) return; // another handler already advanced

        Map<String, Object> completedWave = new HashMap<>();
        completedWave.put("wave", currentWave);
        completedWave.put("agents", new ArrayList<>(waveAgents));
        completedWaves.add(completedWave);

        System.out.printf("%n%s%n%s%sWave %d complete%s  %sCAS advance →%s %s%sWave %d%s%n%s%n",
            BAR, YELLOW, BOLD, currentWave, RST, DIM, RST, YELLOW, BOLD, nextWave, RST, BAR);

        // Dispatch next wave in a transaction then start agent simulators
        dispatchWave(nextWave);
        List<String> nextAgents = WAVES.get(nextWave - 1);
        for (int i = 0; i < nextAgents.size(); i++) {
            final String a = nextAgents.get(i);
            final int    d = 1500 + i * 2500;
            agentFutures.add(simulateAgent(a, nextWave, d));
        }
    }

    // ── Main ──────────────────────────────────────────────────────────────────
    public static void main(String[] args) throws Exception {
        if (URI == null) { System.err.println("Set MONGODB_URI"); System.exit(1); }

        client     = MongoClients.create(URI);
        tasks      = client.getDatabase("verify_demo").getCollection("tasks");
        operations = client.getDatabase("verify_demo").getCollection("operations");

        System.out.printf("%n%s%n%s  watch-waves%s  op=%s%s%s%s%s%n%s%n",
            DBAR, BOLD, RST, CYAN, OP_ID, RST,
            FAIL_AGENT != null ? "  " + RED + "FAIL_AGENT=" + FAIL_AGENT + RST : "",
            ABORT_ROLLBACK    ? "  " + RED + "ABORT_ROLLBACK=1" + RST : "",
            DBAR);

        // Change stream pipeline — filter on the actual diff, not the post-lookup value
        List<Bson> pipeline = List.of(
            Aggregates.match(Filters.and(
                Filters.eq("operationType", "update"),
                Filters.or(
                    Filters.eq("updateDescription.updatedFields.statusCode", S_COMPLETE),
                    Filters.eq("updateDescription.updatedFields.statusCode", S_FAILED)
                )
            ))
        );

        // Run change stream on a dedicated thread — Java sync driver blocks on iteration.
        // Each event is handed off to the pool so the stream reader is never blocked.
        // This mirrors: stream.on('change', event => pool.submit(() -> handle(event)))
        Thread streamThread = new Thread(() -> {
            ChangeStreamIterable<Document> stream = tasks
                .watch(pipeline)
                .fullDocument(FullDocument.UPDATE_LOOKUP);

            for (ChangeStreamDocument<Document> event : stream) {
                pool.submit(() -> handleChange(event));
                if (done.getCount() == 0) break;
            }
        });
        streamThread.setDaemon(true);
        streamThread.start();

        // Kick off wave 1 agents (tasks already seeded by seed.mongosh.js)
        System.out.printf("%s%s▶ WAVE 1%s  %s[%s]  — seeded, agents starting%s%n",
            YELLOW, BOLD, RST, DIM, String.join(", ", WAVES.get(0)), RST);

        List<String> wave1 = WAVES.get(0);
        for (int i = 0; i < wave1.size(); i++) {
            final String a = wave1.get(i);
            final int    d = 1500 + i * 2500;
            agentFutures.add(simulateAgent(a, 1, d));
        }

        // Wait for orchestration to signal done
        done.await();

        // Wait for all in-flight agent simulators before closing
        CompletableFuture.allOf(agentFutures.toArray(new CompletableFuture[0]))
            .get(30, TimeUnit.SECONDS);

        // Abort-rollback verification output
        if (ABORT_ROLLBACK) {
            long rollbackCount = tasks.countDocuments(Filters.and(
                Filters.eq("operationId", OP_ID), Filters.eq("operation", "rollback")));
            Document op = operations.find(Filters.eq("_id", OP_ID)).first();
            System.out.printf("%n%s%n%s  Verification after aborted rollback:%s%n", DBAR, BOLD, RST);
            System.out.printf("  rollback tasks : %s%s%d%s  %s(expect 0)%s%n",
                GREEN, BOLD, rollbackCount, RST, DIM, RST);
            System.out.printf("  waveState      : %s%s%s%s  %s(expect in_progress)%s%n",
                CYAN, BOLD, op != null ? op.getString("waveState") : "null", RST, DIM, RST);
            System.out.printf("%s%n", DBAR);
        }

        pool.shutdown();
        client.close();
    }
}

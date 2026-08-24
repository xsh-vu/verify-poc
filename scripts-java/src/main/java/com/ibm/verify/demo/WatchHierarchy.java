package com.ibm.verify.demo;

// watch-hierarchy — Java conversion of watch-hierarchy.js
//
// Mirrors ZooKeeper's watcher pattern on the IBM Verify agent tree:
//   tenants/agents/{geography}/{datacenter}/{agent}/completed|errors
//
// Two change streams run simultaneously on dedicated threads:
//   taskStream    — reacts to task completions, writes up the tree
//   nodeStream    — passive observer at datacenter + geography level
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.WatchHierarchy
//   MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ java -cp verify-demo.jar com.ibm.verify.demo.WatchHierarchy

import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.client.model.*;
import com.mongodb.client.model.changestream.*;
import org.bson.*;
import org.bson.conversions.Bson;

import java.time.LocalTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;
import java.util.stream.*;

public class WatchHierarchy {

    // ── Config ────────────────────────────────────────────────────────────────
    static final String  URI          = System.getenv("MONGODB_URI");
    static final String  FAIL_AGENT   = System.getenv("FAIL_AGENT");
    static final boolean ABORT_ROLLBACK = "1".equals(System.getenv("ABORT_ROLLBACK"));
    static final String  OP_ID        = "op-demo-001";

    // ── Status codes ──────────────────────────────────────────────────────────
    static final int S_UNKNOWN     = 0;
    static final int S_COMPLETE    = 1;
    static final int S_OPERATIONAL = 2;
    static final int S_STARTED     = 3;
    static final int S_FAILED      = -1;

    // ── Wave topology ─────────────────────────────────────────────────────────
    static final List<List<String>> WAVES = List.of(
        List.of("CLOUDTA", "DPCM", "ENVOPS"),
        List.of("ATTRSVC", "AUTHZ"),
        List.of("APISEC")
    );

    // ── ZooKeeper-equivalent tree: agent → datacenter → geography ─────────────
    static final Map<String, String[]> HIERARCHY = Map.of(
        "CLOUDTA", new String[]{"WDC01", "NorthAmerica"},
        "DPCM",    new String[]{"WDC01", "NorthAmerica"},
        "ENVOPS",  new String[]{"DAL09", "Europe"      },
        "ATTRSVC", new String[]{"DAL09", "Europe"      },
        "AUTHZ",   new String[]{"WDC01", "NorthAmerica"},
        "APISEC",  new String[]{"WDC01", "NorthAmerica"}
    );

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST     = "[0m";
    static final String BOLD    = "[1m";
    static final String DIM     = "[2m";
    static final String GREEN   = "[32m";
    static final String RED     = "[31m";
    static final String YELLOW  = "[33m";
    static final String CYAN    = "[36m";
    static final String MAGENTA = "[35m";
    static final String BAR     = DIM + "─".repeat(58) + RST;
    static final String DBAR    = BOLD + "═".repeat(58) + RST;

    // ── Shared state ──────────────────────────────────────────────────────────
    static final List<Map<String, Object>> completedWaves =
        Collections.synchronizedList(new ArrayList<>());
    static final List<CompletableFuture<Void>> agentFutures =
        Collections.synchronizedList(new ArrayList<>());

    static final CountDownLatch  done      = new CountDownLatch(1);
    static final ExecutorService pool      = Executors.newCachedThreadPool();

    static MongoClient                  client;
    static MongoCollection<Document>    tasks;
    static MongoCollection<Document>    operations;
    static MongoCollection<Document>    nodeStatus;

    // ── Helpers ───────────────────────────────────────────────────────────────
    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
    static String dc(String agent)  { return HIERARCHY.get(agent)[0]; }
    static String geo(String agent) { return HIERARCHY.get(agent)[1]; }

    // ── Agent simulator ───────────────────────────────────────────────────────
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
            System.out.printf("  %s  %s        %s → STARTED  [%s / %s]%s%n",
                ts(), DIM, agent, dc(agent), geo(agent), RST);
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
                System.out.printf("  %s  %s✗%s %sstream:tasks%s      %s%s → FAILED%s  [%s / %s]%n",
                    ts(), RED, RST, BOLD, RST, RED, agent, RST, dc(agent), geo(agent));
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
                System.out.printf("  %s  %s✓%s %sstream:tasks%s      %s%s → COMPLETE%s  [%s / %s]%n",
                    ts(), GREEN, RST, BOLD, RST, GREEN, agent, RST, dc(agent), geo(agent));
            }
        }, pool);
    }

    // ── Wave dispatch (transaction) ───────────────────────────────────────────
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

        String labels = agents.stream()
            .map(a -> a + "(" + dc(a) + ")")
            .collect(Collectors.joining(", "));
        System.out.printf("%n%s%s▶ WAVE %d%s  %s[%s]  — dispatched atomically (tx)%s%n",
            YELLOW, BOLD, waveNumber, RST, DIM, labels, RST);
    }

    // ── bubbleUp — writes completion/error counts up the tree ─────────────────
    // Two sequential writes: datacenter then geography.
    // Each write independently triggers stream:nodeStatus — that's the cascade.
    static void bubbleUp(String agent, String field) {
        Date now = new Date();
        nodeStatus.updateOne(
            Filters.eq("_id", OP_ID + ":" + dc(agent)),
            Updates.combine(Updates.inc(field, 1), Updates.set("lastAgent", agent), Updates.set("lastEvent", now))
        );
        nodeStatus.updateOne(
            Filters.eq("_id", OP_ID + ":" + geo(agent)),
            Updates.combine(Updates.inc(field, 1), Updates.set("lastAgent", agent), Updates.set("lastEvent", now))
        );
    }

    // ── stream:nodeStatus handler — passive observer ──────────────────────────
    // No orchestration here — just display the rollup.
    // Fires because handleTaskChange wrote to nodeStatus via bubbleUp.
    static void handleNodeStatusChange(ChangeStreamDocument<Document> event) {
        Document doc = event.getFullDocument();
        if (doc == null) return;

        int completed = doc.getInteger("completed", 0);
        int errors    = doc.getInteger("errors",    0);
        String lastAgent = doc.getString("lastAgent");

        if ("datacenter".equals(doc.getString("level"))) {
            System.out.printf("  %s    %s↑ stream:nodeStatus%s  %s[DATACENTER]%s  %s%s%s" +
                "  completed:%s%d%s%s  %s← %s%s%n",
                ts(), CYAN, RST, BOLD, RST, CYAN, doc.getString("datacenter"), RST,
                GREEN, completed, RST,
                errors > 0 ? "  errors:" + RED + errors + RST : "",
                DIM, lastAgent, RST);
        } else {
            System.out.printf("  %s      %s↑ stream:nodeStatus%s  %s[GEOGRAPHY]%s   %s%s%s" +
                "  completed:%s%d%s%s  %s← %s%s%n",
                ts(), MAGENTA, RST, BOLD, RST, MAGENTA, doc.getString("geography"), RST,
                GREEN, completed, RST,
                errors > 0 ? "  errors:" + RED + errors + RST : "",
                DIM, lastAgent, RST);
        }
    }

    // ── stream:tasks handler ──────────────────────────────────────────────────
    static void handleTaskChange(ChangeStreamDocument<Document> event) {
        Document doc = event.getFullDocument();
        if (doc == null || !OP_ID.equals(doc.getString("operationId"))) return;

        BsonDocument updatedFields = event.getUpdateDescription() != null
            ? event.getUpdateDescription().getUpdatedFields() : null;
        if (updatedFields == null || !updatedFields.containsKey("statusCode")) return;

        int updatedStatus = updatedFields.getInt32("statusCode").getValue();
        if (updatedStatus != S_COMPLETE && updatedStatus != S_FAILED) return;

        String agent = doc.getString("owner");

        // ── Failure path ──────────────────────────────────────────────────
        if (updatedStatus == S_FAILED) {
            bubbleUp(agent, "errors");

            Document op = operations.find(Filters.eq("_id", OP_ID)).first();
            List<String> partialAgents = op != null
                ? op.getList("completedAgents", String.class) : Collections.emptyList();

            List<Map<String, Object>> wavesToRollback = new ArrayList<>(completedWaves);
            if (partialAgents != null && !partialAgents.isEmpty()) {
                Map<String, Object> pw = new HashMap<>();
                pw.put("wave", op.getInteger("currentWave"));
                pw.put("agents", new ArrayList<>(partialAgents));
                wavesToRollback.add(pw);
            }

            long now = System.currentTimeMillis();
            List<Document> rollbackDocs = new ArrayList<>();
            List<Map<String, Object>> reversed = new ArrayList<>(wavesToRollback);
            Collections.reverse(reversed);
            for (Map<String, Object> entry : reversed) {
                int wNum = (int) entry.get("wave");
                @SuppressWarnings("unchecked")
                List<String> agents = (List<String>) entry.get("agents");
                for (String a : agents) {
                    rollbackDocs.add(new Document()
                        .append("operationId", OP_ID).append("operation", "rollback")
                        .append("wave", wNum).append("owner", a)
                        .append("statusCode", S_UNKNOWN).append("message", null)
                        .append("failedOperation", null).append("failingAgent", agent)
                        .append("taskCreateTime", now).append("agentStartTime", 0L).append("agentEndTime", 0L)
                    );
                }
            }

            if (ABORT_ROLLBACK) {
                try (ClientSession session = client.startSession()) {
                    session.startTransaction();
                    if (!rollbackDocs.isEmpty()) {
                        tasks.insertMany(session, rollbackDocs, new InsertManyOptions().ordered(false));
                    }
                    session.abortTransaction();
                }
                System.out.printf("%n%s%n%s%s  Rollback ABORTED.%s  Nothing persisted.%n%s%n",
                    BAR, RED, BOLD, RST, BAR);

                long rollbackCount = tasks.countDocuments(Filters.and(
                    Filters.eq("operationId", OP_ID), Filters.eq("operation", "rollback")));
                Document op2 = operations.find(Filters.eq("_id", OP_ID)).first();
                System.out.printf("  %sVerification after aborted rollback:%s%n", BOLD, RST);
                System.out.printf("    rollback tasks : %s%s%d%s  %s(expect 0)%s%n", GREEN, BOLD, rollbackCount, RST, DIM, RST);
                System.out.printf("    waveState      : %s%s%s%s  %s(expect in_progress)%s%n",
                    CYAN, BOLD, op2 != null ? op2.getString("waveState") : "null", RST, DIM, RST);
                done.countDown();
                return;
            }

            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> {
                    if (!rollbackDocs.isEmpty()) {
                        tasks.insertMany(session, rollbackDocs, new InsertManyOptions().ordered(false));
                    }
                    operations.updateOne(session,
                        Filters.eq("_id", OP_ID),
                        Updates.combine(Updates.set("waveState", "rolled_back"), Updates.currentDate("updatedAt"))
                    );
                    return null;
                });
            }

            System.out.printf("%n%s%n%s%s  Rollback committed.%s  waveState → rolled_back%n%s%n",
                BAR, RED, BOLD, RST, BAR);
            done.countDown();
            return;
        }

        // ── Complete path ─────────────────────────────────────────────────
        bubbleUp(agent, "completed");

        operations.updateOne(
            Filters.eq("_id", OP_ID),
            Updates.addToSet("completedAgents", agent)
        );

        Document op = operations.find(Filters.eq("_id", OP_ID)).first();
        if (op == null) return;

        int          currentWave     = op.getInteger("currentWave");
        int          totalWaves      = op.getInteger("totalWaves");
        List<String> waveAgents      = WAVES.get(currentWave - 1);
        List<String> completedAgents = op.getList("completedAgents", String.class);

        if (completedAgents == null || !completedAgents.containsAll(waveAgents)) return;

        if (currentWave == totalWaves) {
            operations.findOneAndUpdate(
                Filters.and(Filters.eq("_id", OP_ID), Filters.eq("currentWave", currentWave)),
                Updates.combine(Updates.set("waveState", "complete"), Updates.currentDate("updatedAt"))
            );
            System.out.printf("%n%s%n%s%s  All %d waves complete.%s  waveState → complete%n%s%n",
                DBAR, GREEN, BOLD, totalWaves, RST, DBAR);
            done.countDown();
            return;
        }

        int      nextWave = currentWave + 1;
        Document advanced = operations.findOneAndUpdate(
            Filters.and(Filters.eq("_id", OP_ID), Filters.eq("currentWave", currentWave)),
            Updates.combine(
                Updates.set("completedAgents", new ArrayList<>()),
                Updates.currentDate("updatedAt"),
                Updates.inc("currentWave", 1)
            ),
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
        );
        if (advanced == null) return;

        Map<String, Object> completedWave = new HashMap<>();
        completedWave.put("wave", currentWave);
        completedWave.put("agents", new ArrayList<>(waveAgents));
        completedWaves.add(completedWave);

        System.out.printf("%n%s%n%s%s  Wave %d complete%s  %sCAS advance →%s %s%sWave %d%s%n%s%n",
            BAR, YELLOW, BOLD, currentWave, RST, DIM, RST, YELLOW, BOLD, nextWave, RST, BAR);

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
        nodeStatus = client.getDatabase("verify_demo").getCollection("nodeStatus");

        // Seed nodeStatus rollup docs — reset counts for this run
        nodeStatus.deleteMany(Filters.regex("_id", Pattern.compile("^" + OP_ID + ":")));
        nodeStatus.insertMany(List.of(
            new Document("_id", OP_ID + ":WDC01")
                .append("level", "datacenter").append("datacenter", "WDC01")
                .append("geography", "NorthAmerica").append("completed", 0).append("errors", 0)
                .append("lastAgent", null).append("lastEvent", null),
            new Document("_id", OP_ID + ":DAL09")
                .append("level", "datacenter").append("datacenter", "DAL09")
                .append("geography", "Europe").append("completed", 0).append("errors", 0)
                .append("lastAgent", null).append("lastEvent", null),
            new Document("_id", OP_ID + ":NorthAmerica")
                .append("level", "geography").append("geography", "NorthAmerica")
                .append("completed", 0).append("errors", 0)
                .append("lastAgent", null).append("lastEvent", null),
            new Document("_id", OP_ID + ":Europe")
                .append("level", "geography").append("geography", "Europe")
                .append("completed", 0).append("errors", 0)
                .append("lastAgent", null).append("lastEvent", null)
        ), new InsertManyOptions().ordered(false));

        // Header
        System.out.printf("%n%s%n%s  watch-hierarchy%s  op=%s%s%s%s%s%n",
            DBAR, BOLD, RST, CYAN, OP_ID, RST,
            FAIL_AGENT != null    ? "  " + RED + "FAIL_AGENT=" + FAIL_AGENT + RST : "",
            ABORT_ROLLBACK        ? "  " + RED + "ABORT_ROLLBACK=1" + RST          : "");
        System.out.printf("  %stenants/agents/{geography}/{datacenter}/{agent}/completed|errors%s%n", DIM, RST);
        System.out.printf("%s%n%n", DBAR);
        System.out.printf("  %sAgent → Datacenter → Geography mapping:%s%n", DIM, RST);
        HIERARCHY.entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .forEach(e -> System.out.printf("  %s  %-8s → %s → %s%s%n",
                DIM, e.getKey(), e.getValue()[0], e.getValue()[1], RST));
        System.out.println();

        // ── stream:tasks — active orchestrator ────────────────────────────────
        List<Bson> taskPipeline = List.of(
            Aggregates.match(Filters.and(
                Filters.eq("operationType", "update"),
                Filters.or(
                    Filters.eq("updateDescription.updatedFields.statusCode", S_COMPLETE),
                    Filters.eq("updateDescription.updatedFields.statusCode", S_FAILED)
                )
            ))
        );

        Thread taskStreamThread = new Thread(() -> {
            ChangeStreamIterable<Document> stream = tasks
                .watch(taskPipeline)
                .fullDocument(FullDocument.UPDATE_LOOKUP);
            for (ChangeStreamDocument<Document> event : stream) {
                pool.submit(() -> handleTaskChange(event));
                if (done.getCount() == 0) break;
            }
        });
        taskStreamThread.setDaemon(true);
        taskStreamThread.start();

        // ── stream:nodeStatus — passive observer ──────────────────────────────
        List<Bson> nodePipeline = List.of(
            Aggregates.match(Filters.and(
                Filters.eq("operationType", "update"),
                Filters.regex("documentKey._id", Pattern.compile("^" + OP_ID + ":"))
            ))
        );

        Thread nodeStreamThread = new Thread(() -> {
            ChangeStreamIterable<Document> stream = nodeStatus
                .watch(nodePipeline)
                .fullDocument(FullDocument.UPDATE_LOOKUP);
            for (ChangeStreamDocument<Document> event : stream) {
                handleNodeStatusChange(event);  // passive — safe to call inline
                if (done.getCount() == 0) break;
            }
        });
        nodeStreamThread.setDaemon(true);
        nodeStreamThread.start();

        // Kick off wave 1
        String wave1Label = WAVES.get(0).stream()
            .map(a -> a + "(" + dc(a) + ")")
            .collect(Collectors.joining(", "));
        System.out.printf("%s%s▶ WAVE 1%s  %s[%s]  — seeded, agents starting%s%n",
            YELLOW, BOLD, RST, DIM, wave1Label, RST);

        List<String> wave1 = WAVES.get(0);
        for (int i = 0; i < wave1.size(); i++) {
            final String a = wave1.get(i);
            final int    d = 1500 + i * 2500;
            agentFutures.add(simulateAgent(a, 1, d));
        }

        // Wait for orchestration to finish
        done.await();

        // Grace period for nodeStream to flush final bubbleUp events
        Thread.sleep(400);

        // Wait for all agent simulators before closing
        CompletableFuture.allOf(agentFutures.toArray(new CompletableFuture[0]))
            .get(30, TimeUnit.SECONDS);

        pool.shutdown();
        client.close();
    }
}

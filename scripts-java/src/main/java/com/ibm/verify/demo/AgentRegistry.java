package com.ibm.verify.demo;

import com.mongodb.client.MongoCollection;
import org.bson.Document;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * AgentRegistry — manages the live set of AgentWorker threads.
 *
 * Thread-safe. Agents are keyed by auto-incremented IDs (agent-1, agent-2, …).
 * The counter never resets so IDs are always unique across the session even
 * after removals.
 */
public class AgentRegistry {

    static final String RST    = "\u001B[0m";
    static final String BOLD   = "\u001B[1m";
    static final String DIM    = "\u001B[2m";
    static final String GREEN  = "\u001B[32m";
    static final String YELLOW = "\u001B[33m";
    static final String CYAN   = "\u001B[36m";

    private final ConcurrentHashMap<String, AgentEntry> agents  = new ConcurrentHashMap<>();
    private final AtomicInteger                         counter = new AtomicInteger(0);

    private final MongoCollection<Document> jobQueue;
    private final MongoCollection<Document> sessions;
    private final ObservabilityStore        store;
    private final String                    agentType;
    private final String                    site;

    /** Holds the worker and its backing thread together. */
    private static class AgentEntry {
        final AgentWorker worker;
        final Thread      thread;
        AgentEntry(AgentWorker w, Thread t) { worker = w; thread = t; }
    }

    public AgentRegistry(MongoCollection<Document> jobQueue,
                         MongoCollection<Document> sessions,
                         ObservabilityStore store,
                         String agentType,
                         String site) {
        this.jobQueue  = jobQueue;
        this.sessions  = sessions;
        this.store     = store;
        this.agentType = agentType;
        this.site      = site;
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Creates, starts, and registers a new AgentWorker.
     * @return the new agent's ID
     */
    public String register() {
        String      agentId = "agent-" + counter.incrementAndGet();
        AgentWorker worker  = new AgentWorker(agentId, jobQueue, sessions, store, agentType, site);
        Thread      thread  = new Thread(worker, agentId);
        thread.setDaemon(true);

        agents.put(agentId, new AgentEntry(worker, thread));
        store.ensureAgent(agentId);
        store.recordLifecycle(agentId, "REGISTERED");

        thread.start();

        System.out.println(ts() + " " + YELLOW + BOLD
                + "[registry] " + CYAN + agentId + YELLOW + " REGISTERED" + RST
                + DIM + "  (total live: " + agents.size() + ")" + RST);

        return agentId;
    }

    /**
     * Shuts down and removes an agent by ID.
     * @return true if found and removed, false if ID was not registered
     */
    public boolean deregister(String agentId) {
        AgentEntry entry = agents.remove(agentId);
        if (entry == null) return false;

        entry.worker.shutdown();
        store.recordLifecycle(agentId, "DEREGISTERED");

        System.out.println(ts() + " " + YELLOW + BOLD
                + "[registry] " + CYAN + agentId + YELLOW + " DEREGISTERED" + RST
                + DIM + "  (total live: " + agents.size() + ")" + RST);

        return true;
    }

    /**
     * Simulates a hard crash of an agent: removes it from the registry and stops its
     * heartbeat WITHOUT deleting the session doc, so the SessionMonitor detects the
     * loss exactly as it would a real process death.
     * @return true if found and crashed, false if ID was not registered
     */
    public boolean kill(String agentId) {
        AgentEntry entry = agents.remove(agentId);
        if (entry == null) return false;

        entry.worker.simulateCrash();
        store.recordLifecycle(agentId, "CRASHED");

        System.out.println(ts() + " " + YELLOW + BOLD
                + "[registry] " + CYAN + agentId + YELLOW + " CRASH-SIMULATED" + RST
                + DIM + "  (heartbeat stopped, session left to expire)  (total live: "
                + agents.size() + ")" + RST);

        return true;
    }

    /** Returns a snapshot of currently live agent IDs, sorted. */
    public List<String> liveAgentIds() {
        List<String> ids = new ArrayList<>(agents.keySet());
        ids.sort(String::compareTo);
        return ids;
    }

    /** Shuts down every registered agent (called on JVM shutdown). */
    public void shutdownAll() {
        for (String id : new ArrayList<>(agents.keySet())) {
            deregister(id);
        }
    }

    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
}

package com.ibm.verify.demo;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ObservabilityStore — thread-safe in-memory store for three event categories:
 *
 *   1. Per-job audit  — which agent claimed each job and the outcome.
 *   2. Per-agent totals — claimed / DONE / FAILED counters per agent.
 *   3. Agent lifecycle — REGISTERED / DEREGISTERED events with timestamps.
 *
 * Exposes printReport() for ANSI console output and buildReportJson() for the
 * GET /report HTTP endpoint.
 */
public class ObservabilityStore {

    // ── ANSI colors ───────────────────────────────────────────────────────────
    static final String RST    = "\u001B[0m";
    static final String BOLD   = "\u001B[1m";
    static final String DIM    = "\u001B[2m";
    static final String GREEN  = "\u001B[32m";
    static final String RED    = "\u001B[31m";
    static final String YELLOW = "\u001B[33m";
    static final String CYAN   = "\u001B[36m";
    static final String DBAR   = BOLD + "═".repeat(58) + RST;
    static final String BAR    = DIM  + "─".repeat(58) + RST;

    // ── Internal record types ─────────────────────────────────────────────────

    static class AgentStats {
        final AtomicInteger claimed = new AtomicInteger();
        final AtomicInteger done    = new AtomicInteger();
        final AtomicInteger failed  = new AtomicInteger();
    }

    static class JobRecord {
        final String jobId;
        final String agentId;
        final String outcome;   // "DONE" | "FAILED"
        final String time;

        JobRecord(String jobId, String agentId, String outcome) {
            this.jobId   = jobId;
            this.agentId = agentId;
            this.outcome = outcome;
            this.time    = LocalTime.now().toString().substring(0, 12);
        }
    }

    static class LifecycleEvent {
        final String agentId;
        final String event;   // "REGISTERED" | "DEREGISTERED"
        final String time;

        LifecycleEvent(String agentId, String event) {
            this.agentId = agentId;
            this.event   = event;
            this.time    = LocalTime.now().toString().substring(0, 12);
        }
    }

    // ── Data structures ───────────────────────────────────────────────────────
    // ConcurrentHashMap — multiple AgentWorker threads write concurrently
    private final ConcurrentHashMap<String, AgentStats> agentStats    = new ConcurrentHashMap<>();
    // CopyOnWriteArrayList — writes are rare (one per job), reads are frequent
    private final CopyOnWriteArrayList<JobRecord>       jobRecords    = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<LifecycleEvent>  lifecycleLog  = new CopyOnWriteArrayList<>();

    // ── Public write API ──────────────────────────────────────────────────────

    /** Called by AgentWorker after a job completes (win or lose is handled before this). */
    public void recordJobOutcome(String agentId, String jobId, String outcome) {
        AgentStats stats = agentStats.computeIfAbsent(agentId, k -> new AgentStats());
        stats.claimed.incrementAndGet();
        if ("DONE".equals(outcome))   stats.done.incrementAndGet();
        if ("FAILED".equals(outcome)) stats.failed.incrementAndGet();

        jobRecords.add(new JobRecord(jobId, agentId, outcome));
    }

    /** Called by AgentRegistry when an agent is registered or deregistered. */
    public void recordLifecycle(String agentId, String event) {
        lifecycleLog.add(new LifecycleEvent(agentId, event));
    }

    /** Ensures an agent appears in the summary table even before it claims any jobs. */
    public void ensureAgent(String agentId) {
        agentStats.computeIfAbsent(agentId, k -> new AgentStats());
    }

    // ── Console report ────────────────────────────────────────────────────────

    public void printReport() {
        String now = LocalTime.now().toString().substring(0, 8);

        StringBuilder sb = new StringBuilder();
        sb.append("\n").append(DBAR).append("\n");
        sb.append(BOLD).append("  AGENT SUMMARY").append(RST)
          .append(DIM).append("  (as of ").append(now).append(")").append(RST).append("\n");
        sb.append(BAR).append("\n");

        // ── Section 1: per-agent totals ───────────────────────────────────────
        sb.append(String.format("  %-14s %8s %6s %8s%n",
                BOLD + "Agent" + RST, "Claimed", "Done", "Failed"));

        List<Map.Entry<String, AgentStats>> entries = new ArrayList<>(agentStats.entrySet());
        entries.sort(Comparator.comparing(Map.Entry::getKey));

        if (entries.isEmpty()) {
            sb.append(DIM).append("  (no agents registered yet)").append(RST).append("\n");
        } else {
            for (Map.Entry<String, AgentStats> e : entries) {
                AgentStats s    = e.getValue();
                int        fail = s.failed.get();
                String     failStr = fail > 0 ? RED + fail + RST : String.valueOf(fail);
                sb.append(String.format("  %-14s %8d %6d %8s%n",
                        CYAN + e.getKey() + RST,
                        s.claimed.get(),
                        s.done.get(),
                        failStr));
            }
        }

        // ── Section 2: recent jobs (last 10) ─────────────────────────────────
        sb.append(BAR).append("\n");
        sb.append(BOLD).append("  RECENT JOBS").append(RST)
          .append(DIM).append(" (last 10)").append(RST).append("\n");

        List<JobRecord> records = new ArrayList<>(jobRecords);
        int from = Math.max(0, records.size() - 10);
        List<JobRecord> recent = records.subList(from, records.size());

        if (recent.isEmpty()) {
            sb.append(DIM).append("  (no jobs processed yet)").append(RST).append("\n");
        } else {
            for (JobRecord r : recent) {
                String outcomeColored = "DONE".equals(r.outcome)
                        ? GREEN + r.outcome + RST
                        : RED   + r.outcome + RST;
                // Truncate job ID to 24 chars for readability
                String shortId = r.jobId.length() > 24 ? r.jobId.substring(0, 24) : r.jobId;
                sb.append(String.format("  %-24s  %-12s  %-10s  %s%n",
                        DIM + shortId + RST,
                        CYAN + r.agentId + RST,
                        outcomeColored,
                        DIM + r.time + RST));
            }
        }

        // ── Section 3: lifecycle log ──────────────────────────────────────────
        sb.append(BAR).append("\n");
        sb.append(BOLD).append("  LIFECYCLE LOG").append(RST).append("\n");

        List<LifecycleEvent> events = new ArrayList<>(lifecycleLog);
        if (events.isEmpty()) {
            sb.append(DIM).append("  (no events yet)").append(RST).append("\n");
        } else {
            for (LifecycleEvent ev : events) {
                String evColored = "REGISTERED".equals(ev.event)
                        ? GREEN  + ev.event + RST
                        : YELLOW + ev.event + RST;
                sb.append(String.format("  %s  %-14s  %s%n",
                        DIM + ev.time + RST,
                        CYAN + ev.agentId + RST,
                        evColored));
            }
        }

        sb.append(DBAR);
        System.out.println(sb);
    }

    // ── JSON report (for GET /report) ─────────────────────────────────────────

    /**
     * Builds a hand-crafted JSON string (no external library).
     * Structure:
     * {
     *   "generatedAt": "HH:mm:ss",
     *   "agentSummary": [ { "agentId", "claimed", "done", "failed" }, ... ],
     *   "recentJobs":   [ { "jobId", "agentId", "outcome", "time" }, ... ],
     *   "lifecycleLog": [ { "time", "agentId", "event" }, ... ]
     * }
     */
    public String buildReportJson() {
        String now = LocalTime.now().toString().substring(0, 8);
        StringBuilder sb = new StringBuilder();
        sb.append("{\n");
        sb.append("  \"generatedAt\": \"").append(now).append("\",\n");

        // agentSummary
        sb.append("  \"agentSummary\": [");
        List<Map.Entry<String, AgentStats>> entries = new ArrayList<>(agentStats.entrySet());
        entries.sort(Comparator.comparing(Map.Entry::getKey));
        for (int i = 0; i < entries.size(); i++) {
            AgentStats s = entries.get(i).getValue();
            if (i > 0) sb.append(",");
            sb.append("\n    {\"agentId\":\"").append(esc(entries.get(i).getKey())).append("\"")
              .append(",\"claimed\":").append(s.claimed.get())
              .append(",\"done\":").append(s.done.get())
              .append(",\"failed\":").append(s.failed.get())
              .append("}");
        }
        sb.append(entries.isEmpty() ? "]" : "\n  ]").append(",\n");

        // recentJobs (last 10)
        List<JobRecord> records = new ArrayList<>(jobRecords);
        int from = Math.max(0, records.size() - 10);
        List<JobRecord> recent = records.subList(from, records.size());
        sb.append("  \"recentJobs\": [");
        for (int i = 0; i < recent.size(); i++) {
            JobRecord r = recent.get(i);
            if (i > 0) sb.append(",");
            sb.append("\n    {\"jobId\":\"").append(esc(r.jobId)).append("\"")
              .append(",\"agentId\":\"").append(esc(r.agentId)).append("\"")
              .append(",\"outcome\":\"").append(esc(r.outcome)).append("\"")
              .append(",\"time\":\"").append(esc(r.time)).append("\"")
              .append("}");
        }
        sb.append(recent.isEmpty() ? "]" : "\n  ]").append(",\n");

        // lifecycleLog
        List<LifecycleEvent> events = new ArrayList<>(lifecycleLog);
        sb.append("  \"lifecycleLog\": [");
        for (int i = 0; i < events.size(); i++) {
            LifecycleEvent ev = events.get(i);
            if (i > 0) sb.append(",");
            sb.append("\n    {\"time\":\"").append(esc(ev.time)).append("\"")
              .append(",\"agentId\":\"").append(esc(ev.agentId)).append("\"")
              .append(",\"event\":\"").append(esc(ev.event)).append("\"")
              .append("}");
        }
        sb.append(events.isEmpty() ? "]" : "\n  ]").append("\n");

        sb.append("}");
        return sb.toString();
    }

    /** Minimal JSON string escaping. */
    private static String esc(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}

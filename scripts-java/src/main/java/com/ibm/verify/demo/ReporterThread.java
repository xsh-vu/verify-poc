package com.ibm.verify.demo;

import java.time.LocalTime;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ReporterThread — periodically calls ObservabilityStore.printReport() to
 * dump a formatted summary table to the console.
 *
 * Interval is controlled by the REPORT_INTERVAL_SECS env var (default 10s).
 */
public class ReporterThread implements Runnable {

    static final String RST = "\u001B[0m";
    static final String DIM = "\u001B[2m";

    static final long REPORT_INTERVAL_MS = longEnv("REPORT_INTERVAL_SECS", 10) * 1_000;

    private static long longEnv(String k, long def) {
        String v = System.getenv(k);
        return v != null ? Long.parseLong(v) : def;
    }

    private final ObservabilityStore store;
    private final AtomicBoolean      running = new AtomicBoolean(true);

    public ReporterThread(ObservabilityStore store) {
        this.store = store;
    }

    @Override
    public void run() {
        System.out.println(ts() + " " + DIM
                + "[reporter] started — interval " + (REPORT_INTERVAL_MS / 1_000) + "s" + RST);

        while (running.get()) {
            try {
                Thread.sleep(REPORT_INTERVAL_MS);
                if (running.get()) store.printReport();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        System.out.println(ts() + " " + DIM + "[reporter] stopped" + RST);
    }

    public void shutdown() {
        running.set(false);
    }

    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
}

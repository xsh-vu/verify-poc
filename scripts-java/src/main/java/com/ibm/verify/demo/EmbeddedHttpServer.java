package com.ibm.verify.demo;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * EmbeddedHttpServer — lightweight JDK HttpServer exposing four endpoints:
 *
 *   POST   /agents/add       → register a new agent, returns 201 {"agentId":"agent-N"}
 *   DELETE /agents/{id}      → deregister agent by ID, returns 200 or 404
 *   GET    /agents           → list live agent IDs as JSON array
 *   GET    /report           → full observability report as JSON
 */
public class EmbeddedHttpServer {

    static final String RST = "\u001B[0m";
    static final String DIM = "\u001B[2m";

    static final int HTTP_PORT = intEnv("HTTP_PORT", 8080);

    private static int intEnv(String k, int def) {
        String v = System.getenv(k);
        return v != null ? Integer.parseInt(v) : def;
    }

    private final AgentRegistry     registry;
    private final ObservabilityStore store;
    private       HttpServer         server;

    public EmbeddedHttpServer(AgentRegistry registry, ObservabilityStore store) {
        this.registry = registry;
        this.store    = store;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(HTTP_PORT), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/agents/add", this::handleAdd);
        server.createContext("/agents",     this::handleAgents);  // catches /agents and /agents/{id}
        server.createContext("/report",     this::handleReport);

        server.start();
        System.out.println(ts() + " " + DIM
                + "[http] listening on :" + HTTP_PORT + RST);
    }

    public void stop() {
        if (server != null) server.stop(0);
        System.out.println(ts() + " " + DIM + "[http] stopped" + RST);
    }

    // ── Handlers ──────────────────────────────────────────────────────────────

    /** POST /agents/add  → 201 {"agentId":"agent-N"} */
    private void handleAdd(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            send(ex, 405, "text/plain", "Method Not Allowed");
            return;
        }
        String agentId = registry.register();
        String body    = "{\"agentId\":\"" + agentId + "\"}";
        send(ex, 201, "application/json", body);
    }

    /**
     * Routes /agents and /agents/{id}:
     *   GET    /agents       → list live agents
     *   DELETE /agents/{id}  → deregister
     */
    private void handleAgents(HttpExchange ex) throws IOException {
        String path   = ex.getRequestURI().getPath();          // e.g. "/agents" or "/agents/agent-3"
        String method = ex.getRequestMethod().toUpperCase();

        // Strip trailing slash
        if (path.endsWith("/") && path.length() > 1) path = path.substring(0, path.length() - 1);

        if ("GET".equals(method) && "/agents".equals(path)) {
            // List live agents
            List<String> ids = registry.liveAgentIds();
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < ids.size(); i++) {
                if (i > 0) sb.append(",");
                sb.append("\"").append(ids.get(i)).append("\"");
            }
            sb.append("]");
            send(ex, 200, "application/json", sb.toString());
            return;
        }

        if ("DELETE".equals(method) && path.startsWith("/agents/")) {
            String agentId = path.substring("/agents/".length());
            if (agentId.isEmpty()) {
                send(ex, 400, "text/plain", "Missing agent ID in path");
                return;
            }
            boolean removed = registry.deregister(agentId);
            if (removed) {
                send(ex, 200, "application/json",
                        "{\"removed\":\"" + agentId + "\"}");
            } else {
                send(ex, 404, "application/json",
                        "{\"error\":\"agent not found\",\"agentId\":\"" + agentId + "\"}");
            }
            return;
        }

        send(ex, 404, "text/plain", "Not Found");
    }

    /** GET /report → full observability report as JSON */
    private void handleReport(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            send(ex, 405, "text/plain", "Method Not Allowed");
            return;
        }
        send(ex, 200, "application/json", store.buildReportJson());
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private static void send(HttpExchange ex, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", contentType + "; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    static String ts() {
        return DIM + LocalTime.now().toString().substring(0, 12) + RST;
    }
}

package com.ibm.verify.demo;

import com.mongodb.client.MongoCollection;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.bson.Document;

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
 *   DELETE /agents/{id}      → deregister agent by ID (graceful), returns 200 or 404
 *   POST   /agents/{id}/kill → simulate a crash: stop the heartbeat without cleanup
 *   GET    /agents           → list live agent IDs as JSON array
 *   GET    /sessions         → live agentSessions with heartbeat age as JSON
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

    private final AgentRegistry      registry;
    private final ObservabilityStore store;
    private final MongoCollection<Document> sessions;
    private       HttpServer         server;

    public EmbeddedHttpServer(AgentRegistry registry, ObservabilityStore store,
                              MongoCollection<Document> sessions) {
        this.registry = registry;
        this.store    = store;
        this.sessions = sessions;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(HTTP_PORT), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/agents/add", this::handleAdd);
        server.createContext("/agents",     this::handleAgents);  // /agents, /agents/{id}, /agents/{id}/kill
        server.createContext("/sessions",   this::handleSessions);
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

        // POST /agents/{id}/kill → simulate a crash (heartbeat stops, no cleanup)
        if ("POST".equals(method) && path.startsWith("/agents/") && path.endsWith("/kill")) {
            String agentId = path.substring("/agents/".length(), path.length() - "/kill".length());
            if (agentId.isEmpty()) {
                send(ex, 400, "text/plain", "Missing agent ID in path");
                return;
            }
            boolean killed = registry.kill(agentId);
            send(ex, killed ? 200 : 404, "application/json",
                    killed ? "{\"crashed\":\"" + agentId + "\"}"
                           : "{\"error\":\"agent not found\",\"agentId\":\"" + agentId + "\"}");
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

    /** GET /sessions → live agentSessions with heartbeat age (ms) as JSON */
    private void handleSessions(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            send(ex, 405, "text/plain", "Method Not Allowed");
            return;
        }
        // Compute heartbeat age server-side ($$NOW − lastHeartbeat) so it matches the
        // server-written timestamps rather than mixing in this host's clock.
        List<Document> pipeline = List.of(new Document("$set",
                new Document("heartbeatAgeMs",
                        new Document("$subtract", List.of("$$NOW", "$lastHeartbeat")))));
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (Document s : sessions.aggregate(pipeline)) {
            if (!first) sb.append(",");
            first = false;
            Number ageNum = s.get("heartbeatAgeMs", Number.class);
            long age = ageNum != null ? ageNum.longValue() : -1;
            sb.append("\n  {\"sessionId\":\"").append(s.get("_id")).append("\"")
              .append(",\"agentId\":\"").append(s.getString("agentId")).append("\"")
              .append(",\"agentType\":\"").append(s.getString("agentType")).append("\"")
              .append(",\"site\":\"").append(s.getString("site")).append("\"")
              .append(",\"status\":\"").append(s.getString("status")).append("\"")
              .append(",\"heartbeatAgeMs\":").append(age)
              .append("}");
        }
        sb.append(first ? "]" : "\n]");
        send(ex, 200, "application/json", sb.toString());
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

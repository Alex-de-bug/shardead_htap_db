package com.example.dbapp.rest.impl;

import com.example.dbapp.cluster.Gateway;
import com.example.dbapp.cluster.SqlResult;
import com.example.dbapp.rest.RestServer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class HttpRestServer implements RestServer {

    private final Gateway gateway;
    private final int requestedPort;
    private HttpServer server;
    private ExecutorService executor;

    public HttpRestServer(Gateway gateway, int port) {
        if (gateway == null) throw new IllegalArgumentException("gateway is required");
        if (port < 0 || port > 65535) throw new IllegalArgumentException("invalid port: " + port);
        this.gateway = gateway;
        this.requestedPort = port;
    }

    @Override
    public synchronized void start() {
        if (server != null) throw new IllegalStateException("server already started");
        try {
            server = HttpServer.create(new InetSocketAddress(requestedPort), 0);
            executor = Executors.newCachedThreadPool();
            server.setExecutor(executor);
            server.createContext("/sql", this::handle);
            server.start();
        } catch (IOException e) {
            throw new IllegalStateException("cannot start REST server", e);
        }
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    public synchronized int port() {
        return server == null ? requestedPort : server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 405, errorJson("method not allowed"));
                return;
            }
            String sql = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            SqlResult result = gateway.executeWithMetadata(sql);
            send(exchange, 200, toJson(result));
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            try {
                send(exchange, 400, errorJson(message));
            } catch (IOException ignored) {
                // клиент уже отключился — отвечать некуда
            }
        }
    }

    private static void send(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String toJson(SqlResult result) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\"columns\":[");
        List<String> columns = result.columns();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sb.append(',');
            appendString(sb, columns.get(i));
        }
        sb.append("],\"rows\":[");
        List<List<Object>> rows = result.rows();
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append('[');
            List<Object> row = rows.get(i);
            for (int j = 0; j < row.size(); j++) {
                if (j > 0) sb.append(',');
                appendValue(sb, row.get(j));
            }
            sb.append(']');
        }
        sb.append("],\"rowsAffected\":").append(result.rowsAffected()).append('}');
        return sb.toString();
    }

    private static String errorJson(String message) {
        StringBuilder sb = new StringBuilder("{\"error\":");
        appendString(sb, message);
        return sb.append('}').toString();
    }

    private static void appendValue(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof Number || value instanceof Boolean) {
            sb.append(value);
        } else {
            appendString(sb, String.valueOf(value));
        }
    }

    private static void appendString(StringBuilder sb, String value) {
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        sb.append('"');
    }
}

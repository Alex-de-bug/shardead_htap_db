package com.example.dbapp.rest.impl;

import com.example.dbapp.cluster.Gateway;
import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.cluster.SqlResult;
import com.example.dbapp.cluster.impl.LocalGateway;
import com.example.dbapp.cluster.impl.StaticShardRouter;
import com.example.dbapp.query.impl.LocalQueryEngine;
import com.example.dbapp.query.impl.VolcanoPlanner;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.impl.HybridStorageImpl;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.spill.impl.SpillWorkerImpl;
import com.example.dbapp.storage.spill.impl.WatermarkSpillPolicy;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.impl.InMemoryClog;
import com.example.dbapp.txn.impl.MvccTxnManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HttpRestServerTest {

    @TempDir
    Path tempDir;

    @Test
    void postSqlReturnsJsonWithColumnsRowsAndAffected() throws Exception {
        Gateway gateway = new Gateway() {
            @Override public RowCursor execute(String sql) { throw new UnsupportedOperationException(); }
            @Override public SqlResult executeWithMetadata(String sql) {
                return new SqlResult(
                        List.of("id", "name"),
                        List.of(Arrays.asList(1, "alice"), Arrays.asList(2, null)),
                        2);
            }
        };
        try (HttpRestServer server = new HttpRestServer(gateway, 0)) {
            server.start();
            HttpResponse<String> response = post(server.port(), "SELECT id, name FROM users");
            assertEquals(200, response.statusCode());
            assertEquals("application/json; charset=utf-8",
                    response.headers().firstValue("Content-Type").orElse(""));
            assertEquals("{\"columns\":[\"id\",\"name\"],\"rows\":[[1,\"alice\"],[2,null]],\"rowsAffected\":2}",
                    response.body());
        }
    }

    @Test
    void gatewayErrorBecomes400Json() throws Exception {
        Gateway gateway = new Gateway() {
            @Override public RowCursor execute(String sql) {
                throw new IllegalArgumentException("bad sql \"x\"");
            }
        };
        try (HttpRestServer server = new HttpRestServer(gateway, 0)) {
            server.start();
            HttpResponse<String> response = post(server.port(), "BAD");
            assertEquals(400, response.statusCode());
            assertEquals("{\"error\":\"bad sql \\\"x\\\"\"}", response.body());
        }
    }

    @Test
    void nonPostMethodRejected() throws Exception {
        try (HttpRestServer server = new HttpRestServer(new NoopGateway(), 0)) {
            server.start();
            HttpRequest request = HttpRequest.newBuilder(uri(server.port()))
                    .GET().build();
            HttpResponse<String> response = HttpClient.newHttpClient()
                    .send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(405, response.statusCode());
        }
    }

    @Test
    void endToEndCreateInsertSelectOverHttp() throws Exception {
        try (Harness h = Harness.open(tempDir.resolve("e2e"));
             HttpRestServer server = new HttpRestServer(h.gateway, 0)) {
            server.start();

            assertEquals("{\"columns\":[],\"rows\":[],\"rowsAffected\":0}",
                    post(server.port(), "CREATE TABLE users (id INT PK, name STRING)").body());
            assertEquals("{\"columns\":[],\"rows\":[],\"rowsAffected\":1}",
                    post(server.port(), "INSERT INTO users VALUES (1, 'alice')").body());
            assertEquals("{\"columns\":[\"id\",\"name\"],\"rows\":[[1,\"alice\"]],\"rowsAffected\":0}",
                    post(server.port(), "SELECT * FROM users").body());
        }
    }

    private static HttpResponse<String> post(int port, String sql) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(uri(port))
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString(sql, StandardCharsets.UTF_8))
                .build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static URI uri(int port) {
        return URI.create("http://localhost:" + port + "/sql");
    }

    private static final class NoopGateway implements Gateway {
        @Override public RowCursor execute(String sql) {
            throw new AssertionError("must not be called");
        }
    }

    private static final class Harness implements AutoCloseable {
        final Gateway gateway;
        final FileWal wal;

        Harness(Gateway gateway, FileWal wal) {
            this.gateway = gateway;
            this.wal = wal;
        }

        static Harness open(Path dir) {
            NodeRef self = new NodeRef("node-1");
            InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            FileWal wal = new FileWal(dir.resolve("wal.log"));
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            HybridStorage storage = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog,
                    new WatermarkSpillPolicy(1.0), new SpillWorkerImpl(rs, cs, wal, rs));
            LocalQueryEngine engine = new LocalQueryEngine(new VolcanoPlanner(), storage);
            ShardRouter router = StaticShardRouter.singleNode(self);
            LocalGateway gateway = new LocalGateway(router, engine, self, (node, sql) -> {
                throw new AssertionError("unexpected RPC");
            }, storage);
            return new Harness(gateway, wal);
        }

        @Override public void close() { wal.close(); }
    }
}

package com.example.dbapp.cluster.impl;

import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.RpcTransport;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.cluster.SqlResult;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalGatewayTest {

    @TempDir
    Path tempDir;

    private final NodeRef a = new NodeRef("a");
    private final NodeRef b = new NodeRef("b");
    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0);

    @Test
    void singleNodeExecutesDdlDmlAndSelectWithMetadata() {
        try (Harness h = Harness.open(tempDir, StaticShardRouter.singleNode(a), a, rejectingRpc())) {
            SqlResult create = h.gateway.executeWithMetadata(
                    "CREATE TABLE users (id INT PK SHARD, name STRING)");
            assertEquals(List.of(), create.columns());
            assertTrue(create.rows().isEmpty());
            assertEquals(0, create.rowsAffected());

            SqlResult insert = h.gateway.executeWithMetadata("INSERT INTO users VALUES (1, 'alice')");
            assertEquals(1, insert.rowsAffected());

            SqlResult select = h.gateway.executeWithMetadata("SELECT id, name FROM users");
            assertEquals(List.of("id", "name"), select.columns());
            assertEquals(List.of(List.of(1, "alice")), select.rows());
            assertEquals(0, select.rowsAffected());

            assertEquals(1, h.gateway.executeWithMetadata(
                    "UPDATE users SET name = 'ALICE' WHERE id = 1").rowsAffected());
            assertEquals(1, h.gateway.executeWithMetadata("DELETE FROM users WHERE id = 1").rowsAffected());
        }
    }

    @Test
    void singleNodeAllowsCrossShardQueryWithoutShardKey() {
        try (Harness h = Harness.open(tempDir, StaticShardRouter.singleNode(a), a, rejectingRpc())) {
            h.gateway.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            h.gateway.execute("INSERT INTO users VALUES (1, 'a')").close();
            h.gateway.execute("INSERT INTO users VALUES (2, 'b')").close();

            SqlResult result = h.gateway.executeWithMetadata("SELECT COUNT(*) FROM users");
            assertEquals(List.of("count(*)"), result.columns());
            assertEquals(List.of(List.of(2L)), result.rows());

            SqlResult all = h.gateway.executeWithMetadata("SELECT * FROM users ORDER BY id ASC");
            assertEquals(List.of("id", "name"), all.columns());
            assertEquals(2, all.rows().size());
        }
    }

    @Test
    void multiNodeRoutesInsertAndSelectByShardKey() {
        AtomicReference<NodeRef> target = new AtomicReference<>();
        AtomicReference<String> sqlSeen = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();
        RpcTransport rpc = (node, sql) -> {
            target.set(node);
            sqlSeen.set(sql);
            calls.incrementAndGet();
            return new SqlResult(List.of("id", "name"), List.of(List.of(1, "remote")), 1);
        };
        try (Harness h = Harness.open(tempDir, multiNode(), a, rpc)) {
            h.gateway.execute("CREATE TABLE users (id INT PK, name STRING)").close();

            SqlResult remoteInsert = h.gateway.executeWithMetadata("INSERT INTO users VALUES (1, 'remote')");
            assertEquals(b, target.get());
            assertEquals("INSERT INTO users VALUES (1, 'remote')", sqlSeen.get());
            assertEquals(1, remoteInsert.rowsAffected());
            assertTrue(h.storage.get(users, new RowKey(1)).isEmpty(), "remote insert не попал в локальный rs");

            h.gateway.execute("INSERT INTO users VALUES (0, 'local')").close();
            assertEquals(1, calls.get(), "локальный шард не идёт через RPC");
            assertEquals("local", h.storage.get(users, new RowKey(0)).orElseThrow().values()[1]);

            try (RowCursor c = h.gateway.execute("SELECT * FROM users WHERE id = 1")) {
                assertTrue(c.next());
                assertArrayEquals(new Object[]{1, "remote"}, c.row().values());
            }
            assertEquals(2, calls.get());
        }
    }

    @Test
    void multiNodeRejectsQueryWithoutShardKey() {
        try (Harness h = Harness.open(tempDir, multiNode(), a, rejectingRpc())) {
            h.gateway.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            assertThrows(IllegalArgumentException.class,
                    () -> h.gateway.executeWithMetadata("SELECT * FROM users"));
        }
    }

    @Test
    void multiNodeRejectsWhereOnNonShardKey() {
        try (Harness h = Harness.open(tempDir, multiNode(), a, rejectingRpc())) {
            h.gateway.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            assertThrows(IllegalArgumentException.class,
                    () -> h.gateway.executeWithMetadata("SELECT * FROM users WHERE name = 'x'"));
        }
    }

    private ShardRouter multiNode() {
        return new StaticShardRouter(Map.of(
                new ShardId(0), new ShardInfo(a, List.of()),
                new ShardId(1), new ShardInfo(b, List.of())), a);
    }

    private static RpcTransport rejectingRpc() {
        return (node, sql) -> {
            throw new AssertionError("unexpected RPC to " + node.id());
        };
    }

    private static final class Harness implements AutoCloseable {
        final HybridStorage storage;
        final LocalGateway gateway;
        final FileWal wal;

        Harness(HybridStorage storage, LocalGateway gateway, FileWal wal) {
            this.storage = storage;
            this.gateway = gateway;
            this.wal = wal;
        }

        static Harness open(Path dir, ShardRouter router, NodeRef self, RpcTransport rpc) {
            Path root = dir.resolve("gateway");
            InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
            DiskColumnStore cs = new DiskColumnStore(root.resolve("col"));
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            FileWal wal = new FileWal(root.resolve("wal.log"));
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            HybridStorage storage = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog,
                    new WatermarkSpillPolicy(1.0), new SpillWorkerImpl(rs, cs, wal, rs));
            LocalQueryEngine engine = new LocalQueryEngine(new VolcanoPlanner(), storage);
            LocalGateway gateway = new LocalGateway(router, engine, self, rpc, storage);
            return new Harness(storage, gateway, wal);
        }

        @Override public void close() { wal.close(); }
    }
}

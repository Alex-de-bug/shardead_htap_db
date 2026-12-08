package com.example.dbapp.query.impl;

import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import com.example.dbapp.query.QueryEngine;
import com.example.dbapp.query.impl.plan.CreateTablePlan;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalQueryEngineTest {

    @TempDir
    Path tempDir;

    @Test
    void createTablePlanIsBuiltFromSql() {
        PhysicalPlan plan = new VolcanoPlanner().plan("CREATE TABLE users (id INT PK SHARD, name STRING)");
        CreateTablePlan ctp = assertInstanceOf(CreateTablePlan.class, plan);
        assertEquals("users", ctp.table().name());
        assertEquals(2, ctp.schema().columns().size());
        assertEquals(0, ctp.schema().pkIndex());
        assertEquals(0, ctp.schema().shardKeyIndex());
    }

    @Test
    void shardKeyModifierAliasAccepted() {
        PhysicalPlan plan = new VolcanoPlanner().plan(
                "CREATE TABLE t (id INT PK SHARDKEY, name STRING)");
        CreateTablePlan ctp = (CreateTablePlan) plan;
        assertEquals(0, ctp.schema().shardKeyIndex());
    }

    @Test
    void defaultShardKeyEqualsPkWhenNotSpecified() {
        PhysicalPlan plan = new VolcanoPlanner().plan("CREATE TABLE t (id INT PK, name STRING)");
        CreateTablePlan ctp = (CreateTablePlan) plan;
        assertEquals(ctp.schema().pkIndex(), ctp.schema().shardKeyIndex());
    }

    @Test
    void createTableWithoutPkRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new VolcanoPlanner().plan("CREATE TABLE t (id INT, name STRING)"));
    }

    @Test
    void unknownStatementRejected() {
        assertThrows(UnsupportedOperationException.class,
                () -> new VolcanoPlanner().plan("DROP TABLE t"));
    }

    @Test
    void executingCreateTableSqlActuallyCreatesTable() {
        try (Resources r = Resources.open(tempDir)) {
            try (RowCursor result = r.engine.execute("CREATE TABLE users (id INT PK, name STRING)")) {
                assertFalse(result.next(), "DDL возвращает пустой курсор");
            }
            Schema s = r.storage.schema(new TableId("users"));
            assertEquals(2, s.columns().size());
            assertEquals(ColumnType.INT, s.columns().get(0).type());
            assertEquals(ColumnType.STRING, s.columns().get(1).type());
        }
    }

    @Test
    void insertPlanContainsParsedLiterals() {
        PhysicalPlan plan = new VolcanoPlanner().plan("INSERT INTO users VALUES (42, 'alice')");
        var ip = assertInstanceOf(com.example.dbapp.query.impl.plan.InsertPlan.class, plan);
        assertEquals("users", ip.table().name());
        assertEquals(2, ip.values().length);
        assertEquals(42, ip.values()[0]);
        assertEquals("alice", ip.values()[1]);
    }

    @Test
    void insertPlanAcceptsLongLiterals() {
        PhysicalPlan plan = new VolcanoPlanner().plan("INSERT INTO t VALUES (9999999999)");
        var ip = (com.example.dbapp.query.impl.plan.InsertPlan) plan;
        assertEquals(9999999999L, ip.values()[0]);
    }

    @Test
    void scanPlanContainsTable() {
        PhysicalPlan plan = new VolcanoPlanner().plan("SELECT * FROM users");
        var sp = assertInstanceOf(com.example.dbapp.query.impl.plan.ScanPlan.class, plan);
        assertEquals("users", sp.table().name());
    }

    @Test
    void executeInsertActuallyAddsRowAndSelectReturnsIt() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO users VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO users VALUES (2, 'bob')").close();

            List<Object> ids = new ArrayList<>();
            List<Object> names = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT * FROM users")) {
                while (c.next()) {
                    ids.add(c.row().values()[0]);
                    names.add(c.row().values()[1]);
                }
            }
            assertEquals(2, ids.size());
            assertTrue(ids.contains(1) && ids.contains(2));
            assertTrue(names.contains("alice") && names.contains("bob"));
        }
    }

    @Test
    void insertOnUnknownTableThrows() {
        try (Resources r = Resources.open(tempDir)) {
            assertThrows(IllegalArgumentException.class,
                    () -> r.engine.execute("INSERT INTO ghost VALUES (1)"));
        }
    }

    @Test
    void selectWithWhereFiltersRows() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'bob')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'carl')").close();

            List<Object> names = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT * FROM t WHERE id = 2")) {
                while (c.next()) names.add(c.row().values()[1]);
            }
            assertEquals(List.of("bob"), names);
        }
    }

    @Test
    void selectWithProjectionReturnsOnlyRequestedColumnsInOrder() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'bob')").close();

            List<Object[]> rows = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT name, id FROM t")) {
                while (c.next()) rows.add(c.row().values());
            }
            assertEquals(2, rows.size());
            assertArrayEquals(new Object[]{"alice", 1}, rows.get(0));
            assertArrayEquals(new Object[]{"bob", 2}, rows.get(1));
        }
    }

    @Test
    void selectWithOrderBySortsRows() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'carl')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'alice')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'bob')").close();

            List<Object> names = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT name FROM t ORDER BY name ASC")) {
                while (c.next()) names.add(c.row().values()[0]);
            }
            assertEquals(List.of("alice", "bob", "carl"), names);
        }
    }

    @Test
    void selectWithWhereAndDescendingOrder() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'b')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'c')").close();

            List<Object> ids = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT id FROM t WHERE name = 'c' ORDER BY id DESC")) {
                while (c.next()) ids.add(c.row().values()[0]);
            }
            assertEquals(List.of(3), ids);
        }
    }

    @Test
    void selectCountStarReturnsSingleRow() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'b')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'c')").close();

            try (RowCursor c = r.engine.execute("SELECT COUNT(*) FROM t")) {
                assertTrue(c.next());
                assertEquals(3L, c.row().values()[0]);
                assertFalse(c.next());
            }
        }
    }

    @Test
    void selectGroupByCountsRows() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'b')").close();

            List<Object[]> rows = new ArrayList<>();
            try (RowCursor c = r.engine.execute(
                    "SELECT name, COUNT(*) FROM t GROUP BY name ORDER BY name ASC")) {
                while (c.next()) rows.add(c.row().values());
            }
            assertEquals(2, rows.size());
            assertArrayEquals(new Object[]{"a", 2L}, rows.get(0));
            assertArrayEquals(new Object[]{"b", 1L}, rows.get(1));
        }
    }

    @Test
    void selectSumAggregate() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (10, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (20, 'b')").close();

            try (RowCursor c = r.engine.execute("SELECT SUM(id) FROM t")) {
                assertTrue(c.next());
                assertEquals(30L, c.row().values()[0]);
            }
        }
    }

    @Test
    void aggregateWithPlainColumnRequiresGroupBy() {
        assertThrows(IllegalArgumentException.class,
                () -> new VolcanoPlanner().plan("SELECT name, COUNT(*) FROM t"));
    }

    @Test
    void joinPlanParsesBareJoinColumn() {
        PhysicalPlan plan = new VolcanoPlanner().plan("SELECT * FROM users JOIN profiles ON id");
        var jp = assertInstanceOf(com.example.dbapp.query.impl.plan.JoinPlan.class, plan);
        assertEquals("users", jp.left().name());
        assertEquals("profiles", jp.right().name());
        assertEquals("id", jp.joinColumn());
    }

    @Test
    void joinPlanParsesQualifiedJoinColumns() {
        PhysicalPlan plan = new VolcanoPlanner().plan(
                "SELECT * FROM users JOIN profiles ON users.id = profiles.id");
        var jp = (com.example.dbapp.query.impl.plan.JoinPlan) plan;
        assertEquals("id", jp.joinColumn());
    }

    @Test
    void executeJoinReturnsCombinedLeftAndRightColumns() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            r.engine.execute("CREATE TABLE profiles (id INT PK, city STRING)").close();
            r.engine.execute("INSERT INTO users VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO users VALUES (2, 'bob')").close();
            r.engine.execute("INSERT INTO profiles VALUES (1, 'NY')").close();
            r.engine.execute("INSERT INTO profiles VALUES (2, 'SF')").close();

            List<Object[]> rows = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT * FROM users JOIN profiles ON id ORDER BY id ASC")) {
                while (c.next()) rows.add(c.row().values());
            }
            assertEquals(2, rows.size());
            assertArrayEquals(new Object[]{1, "alice", 1, "NY"}, rows.get(0));
            assertArrayEquals(new Object[]{2, "bob", 2, "SF"}, rows.get(1));
        }
    }

    @Test
    void executeJoinAppliesWhereToLeftTable() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            r.engine.execute("CREATE TABLE profiles (id INT PK, city STRING)").close();
            r.engine.execute("INSERT INTO users VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO users VALUES (2, 'bob')").close();
            r.engine.execute("INSERT INTO profiles VALUES (1, 'NY')").close();
            r.engine.execute("INSERT INTO profiles VALUES (2, 'SF')").close();

            List<Object> names = new ArrayList<>();
            try (RowCursor c = r.engine.execute(
                    "SELECT * FROM users JOIN profiles ON id WHERE name = 'bob'")) {
                while (c.next()) names.add(c.row().values()[1]);
            }
            assertEquals(List.of("bob"), names);
        }
    }

    @Test
    void joinOnDifferentColumnNamesRejected() {
        assertThrows(UnsupportedOperationException.class,
                () -> new VolcanoPlanner().plan(
                        "SELECT * FROM users JOIN profiles ON users.id = profiles.user_id"));
    }

    @Test
    void selectWithGreaterThanWhere() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            for (int i = 1; i <= 10; i++) {
                r.engine.execute("INSERT INTO t VALUES (" + i + ", 'n" + i + "')").close();
            }

            List<Object> ids = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT id FROM t WHERE id > 5 ORDER BY id ASC")) {
                while (c.next()) ids.add(c.row().values()[0]);
            }
            assertEquals(List.of(6, 7, 8, 9, 10), ids);
        }
    }

    @Test
    void selectWithOtherComparisonOperators() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            for (int i = 1; i <= 5; i++) {
                r.engine.execute("INSERT INTO t VALUES (" + i + ", 'n" + i + "')").close();
            }

            assertEquals(List.of(1, 2), idsOf(r, "SELECT id FROM t WHERE id <= 2 ORDER BY id ASC"));
            assertEquals(List.of(4, 5), idsOf(r, "SELECT id FROM t WHERE id >= 4 ORDER BY id ASC"));
            assertEquals(List.of(1, 2, 3, 4), idsOf(r, "SELECT id FROM t WHERE id < 5 ORDER BY id ASC"));
            assertEquals(List.of(2, 3, 4, 5), idsOf(r, "SELECT id FROM t WHERE id <> 1 ORDER BY id ASC"));
        }
    }

    @Test
    void updateAndDeleteSupportComparisonWhere() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            for (int i = 1; i <= 5; i++) {
                r.engine.execute("INSERT INTO t VALUES (" + i + ", 'n" + i + "')").close();
            }

            r.engine.execute("UPDATE t SET name = 'big' WHERE id > 3").close();
            assertEquals(List.of("n1", "n2", "n3", "big", "big"),
                    namesOf(r, "SELECT name FROM t ORDER BY id ASC"));

            r.engine.execute("DELETE FROM t WHERE id <= 2").close();
            assertEquals(List.of(3, 4, 5), idsOf(r, "SELECT id FROM t ORDER BY id ASC"));
        }
    }

    private static List<Object> idsOf(Resources r, String sql) {
        List<Object> ids = new ArrayList<>();
        try (RowCursor c = r.engine.execute(sql)) {
            while (c.next()) ids.add(c.row().values()[0]);
        }
        return ids;
    }

    private static List<Object> namesOf(Resources r, String sql) {
        List<Object> names = new ArrayList<>();
        try (RowCursor c = r.engine.execute(sql)) {
            while (c.next()) names.add(c.row().values()[0]);
        }
        return names;
    }

    @Test
    void sqlSeesRowsAfterAutoSpillAndCanUpdateDeleteThem() {
        try (Resources r = Resources.open(tempDir, 16L, 0.5)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'a')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'b')").close();
            r.engine.execute("INSERT INTO t VALUES (3, 'c')").close();

            assertEquals(3, idsOf(r, "SELECT id FROM t ORDER BY id ASC").size(),
                    "SELECT видит строки после spill");
            assertEquals(List.of(3L), idsOf(r, "SELECT COUNT(*) FROM t"));

            assertEquals(1, r.engine.execute("UPDATE t SET name = 'B' WHERE id = 2").rowsAffected());
            assertEquals(List.of("B"), namesOf(r, "SELECT name FROM t WHERE id = 2"));
            assertEquals(1, r.engine.execute("DELETE FROM t WHERE id = 3").rowsAffected());

            assertEquals(List.of(1, 2), idsOf(r, "SELECT id FROM t ORDER BY id ASC"));
            assertEquals(List.of(2L), idsOf(r, "SELECT COUNT(*) FROM t"));
        }
    }

    @Test
    void sqlJoinAndGroupBySeeRowsAfterSpill() {
        try (Resources r = Resources.open(tempDir, 16L, 0.5)) {
            r.engine.execute("CREATE TABLE users (id INT PK, name STRING)").close();
            r.engine.execute("CREATE TABLE profiles (id INT PK, city STRING)").close();
            r.engine.execute("INSERT INTO users VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO users VALUES (2, 'bob')").close();
            r.engine.execute("INSERT INTO profiles VALUES (1, 'NY')").close();
            r.engine.execute("INSERT INTO profiles VALUES (2, 'SF')").close();

            List<Object[]> joined = new ArrayList<>();
            try (RowCursor c = r.engine.execute(
                    "SELECT * FROM users JOIN profiles ON id ORDER BY id ASC")) {
                while (c.next()) joined.add(c.row().values());
            }
            assertEquals(2, joined.size());
            assertArrayEquals(new Object[]{1, "alice", 1, "NY"}, joined.get(0));
            assertArrayEquals(new Object[]{2, "bob", 2, "SF"}, joined.get(1));

            r.engine.execute("CREATE TABLE groups (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO groups VALUES (1, 'a')").close();
            r.engine.execute("INSERT INTO groups VALUES (2, 'a')").close();
            r.engine.execute("INSERT INTO groups VALUES (3, 'b')").close();
            List<Object[]> grouped = new ArrayList<>();
            try (RowCursor c = r.engine.execute(
                    "SELECT name, COUNT(*) FROM groups GROUP BY name ORDER BY name ASC")) {
                while (c.next()) grouped.add(c.row().values());
            }
            assertEquals(2, grouped.size());
            assertArrayEquals(new Object[]{"a", 2L}, grouped.get(0));
            assertArrayEquals(new Object[]{"b", 1L}, grouped.get(1));
        }
    }

    @Test
    void updateSetWhereReplacesValueOfMatchingRow() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'bob')").close();

            r.engine.execute("UPDATE t SET name = 'BOB' WHERE id = 2").close();

            List<Object> names = new ArrayList<>();
            try (RowCursor c = r.engine.execute("SELECT * FROM t")) {
                while (c.next()) names.add(c.row().values()[1]);
            }
            assertTrue(names.contains("alice"));
            assertTrue(names.contains("BOB"));
            assertFalse(names.contains("bob"), "старое значение заменено");
        }
    }

    @Test
    void deleteWhereRemovesMatchingRow() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'alice')").close();
            r.engine.execute("INSERT INTO t VALUES (2, 'bob')").close();

            r.engine.execute("DELETE FROM t WHERE id = 1").close();

            int rows = 0;
            try (RowCursor c = r.engine.execute("SELECT * FROM t")) {
                while (c.next()) rows++;
            }
            assertEquals(1, rows, "осталась одна строка");
        }
    }

    @Test
    void updateWithoutWhereRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new VolcanoPlanner().plan("UPDATE t SET name = 'x'"));
    }

    @Test
    void deleteWithoutWhereRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new VolcanoPlanner().plan("DELETE FROM t"));
    }

    @Test
    void updatePkColumnRejected() {
        try (Resources r = Resources.open(tempDir)) {
            r.engine.execute("CREATE TABLE t (id INT PK, name STRING)").close();
            r.engine.execute("INSERT INTO t VALUES (1, 'a')").close();
            assertThrows(UnsupportedOperationException.class,
                    () -> r.engine.execute("UPDATE t SET id = 2 WHERE id = 1"));
        }
    }

    @Test
    void tokenizerSplitsPunctuationAsSeparateTokens() {
        List<String> tokens = SimpleSqlParser.tokenize("CREATE TABLE t (id INT, name STRING)");
        assertTrue(tokens.contains("("));
        assertTrue(tokens.contains(")"));
        assertTrue(tokens.contains(","));
        assertEquals(List.of("CREATE", "TABLE", "t", "(", "id", "INT", ",", "name", "STRING", ")"),
                tokens);
    }

    private static final class Resources implements AutoCloseable {
        final HybridStorage storage;
        final QueryEngine engine;
        final FileWal wal;

        Resources(HybridStorage s, QueryEngine e, FileWal w) {
            this.storage = s; this.engine = e; this.wal = w;
        }

        static Resources open(Path dir) {
            return open(dir, 1024L * 1024, 1.0);
        }

        static Resources open(Path dir, long rowstoreLimit, double threshold) {
            InMemoryRowStore rs = new InMemoryRowStore(rowstoreLimit);
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            FileWal wal = new FileWal(dir.resolve("wal.log"));
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            WatermarkSpillPolicy policy = new WatermarkSpillPolicy(threshold);
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            HybridStorage hs = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog, policy, worker);
            VolcanoPlanner planner = new VolcanoPlanner();
            LocalQueryEngine engine = new LocalQueryEngine(planner, hs);
            return new Resources(hs, engine, wal);
        }

        @Override public void close() { wal.close(); }
    }
}

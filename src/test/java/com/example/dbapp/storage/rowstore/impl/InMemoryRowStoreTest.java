package com.example.dbapp.storage.rowstore.impl;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.AggregateFunction;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import com.example.dbapp.txn.Snapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryRowStoreTest {

    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0
    );

    @Test
    void bytesLimitReturnsConstructorValue() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        assertEquals(1024L, rs.bytesLimit());
    }

    @Test
    void createdTableIsListed() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertEquals(usersSchema, rs.schema(users));
        assertTrue(toList(rs.tables()).contains(users));
    }

    @Test
    void unknownTableThrows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        assertThrows(IllegalArgumentException.class, () -> rs.schema(users));
    }

    @Test
    void emptyTableHasZeroBytesAndRows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertEquals(0L, rs.bytesUsed());
        assertEquals(0L, rs.estimateRowCount(users));
    }

    @Test
    void insertVisibleViaGet() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "alice"));
        assertEquals("alice", rs.get(users, new RowKey(1)).orElseThrow().values()[1]);
    }

    @Test
    void duplicateInsertThrows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "alice"));
        assertThrows(IllegalStateException.class, () -> rs.insert(users, row(1, "bob")));
    }

    @Test
    void updateReplacesExistingRow() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "alice"));
        rs.update(users, row(1, "ALICE"));
        assertEquals("ALICE", rs.get(users, new RowKey(1)).orElseThrow().values()[1]);
    }

    @Test
    void updateOfMissingKeyThrows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalStateException.class, () -> rs.update(users, row(99, "x")));
    }

    @Test
    void snapshotReadsOlderVisibleVersion() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        TxnId x1 = new TxnId(1);
        TxnId x2 = new TxnId(2);
        TxnId x3 = new TxnId(3);

        rs.apply(new Mutation(Op.INSERT, users, new RowKey(1), row(1, "v1"), x1));
        Snapshot snap1 = xid -> xid == null || x1.equals(xid);

        rs.apply(new Mutation(Op.UPDATE, users, new RowKey(1), row(1, "v2"), x2));
        Snapshot snap2 = xid -> xid == null || x1.equals(xid) || x2.equals(xid);

        assertEquals("v1", rs.get(users, new RowKey(1), snap1).orElseThrow().values()[1]);
        assertEquals("v2", rs.get(users, new RowKey(1), snap2).orElseThrow().values()[1]);
        assertEquals("v2", rs.get(users, new RowKey(1)).orElseThrow().values()[1]);

        rs.apply(new Mutation(Op.DELETE, users, new RowKey(1), null, x3));
        assertEquals("v2", rs.get(users, new RowKey(1), snap2).orElseThrow().values()[1],
                "старый snapshot видит версию до delete");
        assertTrue(rs.get(users, new RowKey(1)).isEmpty(), "latest видит delete");
        assertEquals(0L, rs.estimateRowCount(users));
    }

    @Test
    void scanWithSnapshotReturnsVisibleVersion() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        TxnId x1 = new TxnId(1);
        TxnId x2 = new TxnId(2);
        rs.apply(new Mutation(Op.INSERT, users, new RowKey(1), row(1, "v1"), x1));
        Snapshot snap1 = xid -> xid == null || x1.equals(xid);
        rs.apply(new Mutation(Op.UPDATE, users, new RowKey(1), row(1, "v2"), x2));

        List<Object> old = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users).snapshot(snap1).build())) {
            while (c.next()) old.add(c.row().values()[1]);
        }
        assertEquals(List.of("v1"), old);

        List<Object> latest = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users).build())) {
            while (c.next()) latest.add(c.row().values()[1]);
        }
        assertEquals(List.of("v2"), latest);
    }

    @Test
    void applyUpdateUpsertsAndDeleteIsIdempotent() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        TxnId x1 = new TxnId(1);
        rs.apply(new Mutation(Op.UPDATE, users, new RowKey(5), row(5, "upsert"), x1));
        assertEquals("upsert", rs.get(users, new RowKey(5)).orElseThrow().values()[1]);
        rs.apply(new Mutation(Op.DELETE, users, new RowKey(99), null, new TxnId(2)));
        assertTrue(rs.get(users, new RowKey(99)).isEmpty());
    }

    @Test
    void deleteRemovesRow() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "alice"));
        rs.delete(users, new RowKey(1));
        assertTrue(rs.get(users, new RowKey(1)).isEmpty());
    }

    @Test
    void deleteOfMissingKeyThrows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalStateException.class, () -> rs.delete(users, new RowKey(99)));
    }

    @Test
    void bytesUsedGrowsAndShrinksWithMutations() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertEquals(0L, rs.bytesUsed());
        rs.insert(users, row(1, "alice"));
        long afterInsert = rs.bytesUsed();
        assertTrue(afterInsert > 0, "bytesUsed растёт после insert");
        rs.delete(users, new RowKey(1));
        assertEquals(0L, rs.bytesUsed(), "bytesUsed возвращается в 0 после delete последней строки");
    }

    @Test
    void drainReturnsAllRowsAndEmptiesTable() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));

        List<Integer> drained = new ArrayList<>();
        try (RowCursor c = rs.drain(users)) {
            while (c.next()) drained.add((Integer) c.row().key().value());
        }
        assertEquals(3, drained.size());
        assertTrue(drained.containsAll(List.of(1, 2, 3)));
        assertEquals(0L, rs.estimateRowCount(users), "таблица пуста после drain");
        assertEquals(0L, rs.bytesUsed(), "bytesUsed обнулён после drain");
        assertEquals(usersSchema, rs.schema(users), "схема сохранилась");
    }

    @Test
    void scanAppliesFilter() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        List<Integer> seen = new ArrayList<>();
        try (RowCursor c = rs.scan(
                ScanSpecification.builder(users).filter(r -> ((Integer) r.key().value()) >= 2).build())) {
            while (c.next()) seen.add((Integer) c.row().key().value());
        }
        assertEquals(2, seen.size());
        assertTrue(seen.containsAll(List.of(2, 3)));
    }

    @Test
    void scanAppliesProjectionInGivenOrder() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        List<Object[]> seen = new ArrayList<>();
        try (RowCursor c = rs.scan(
                ScanSpecification.builder(users).projection(List.of("name", "id")).build())) {
            while (c.next()) seen.add(c.row().values());
        }
        assertEquals(2, seen.size());
        assertArrayEquals(new Object[]{"a", 1}, seen.get(0));
        assertArrayEquals(new Object[]{"b", 2}, seen.get(1));
    }

    @Test
    void scanSortsRowsBySortKey() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "c"));
        rs.insert(users, row(2, "a"));
        rs.insert(users, row(3, "b"));
        List<Object> names = new ArrayList<>();
        try (RowCursor c = rs.scan(
                ScanSpecification.builder(users).sort(List.of(SortKey.asc("name"))).build())) {
            while (c.next()) names.add(c.row().values()[1]);
        }
        assertEquals(List.of("a", "b", "c"), names);
    }

    @Test
    void scanSortsBeforeProjection() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        List<Object> names = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .sort(List.of(SortKey.desc("id")))
                .projection(List.of("name"))
                .build())) {
            while (c.next()) names.add(c.row().values()[0]);
        }
        assertEquals(List.of("c", "b", "a"), names);
    }

    @Test
    void scanRejectsUnknownProjectionColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> rs.scan(ScanSpecification.builder(users).projection(List.of("ghost")).build()));
    }

    @Test
    void scanRejectsUnknownSortColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> rs.scan(ScanSpecification.builder(users).sort(List.of(SortKey.asc("ghost"))).build()));
    }

    @Test
    void scanComputesCountStarWithoutGroupBy() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(Aggregate.countStar(null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{3L}, rows.get(0));
    }

    @Test
    void scanGroupsByColumnAndCounts() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "a"));
        rs.insert(users, row(3, "b"));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .groupBy(List.of("name"))
                .aggregates(List.of(Aggregate.countStar(null)))
                .sort(List.of(SortKey.asc("name")))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{"a", 2L}, rows.get(0));
        assertArrayEquals(new Object[]{"b", 1L}, rows.get(1));
    }

    @Test
    void scanComputesSumMinMaxAvg() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(
                        new Aggregate(AggregateFunction.SUM, "id", null),
                        new Aggregate(AggregateFunction.MIN, "id", null),
                        new Aggregate(AggregateFunction.MAX, "id", null),
                        new Aggregate(AggregateFunction.AVG, "id", null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{6L, 1, 3, 2.0}, rows.get(0));
    }

    @Test
    void scanCountSkipsNullValuesButStarCountsThem() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, new Row(new RowKey(1), new Object[]{1, null}));
        rs.insert(users, row(2, "b"));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(
                        Aggregate.countStar(null),
                        new Aggregate(AggregateFunction.COUNT, "name", null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertArrayEquals(new Object[]{2L, 1L}, rows.get(0));
    }

    @Test
    void scanCountOnEmptyTableReturnsZeroRow() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = rs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(Aggregate.countStar(null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{0L}, rows.get(0));
    }

    @Test
    void scanRejectsUnknownAggregateColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> rs.scan(ScanSpecification.builder(users)
                        .aggregates(List.of(new Aggregate(AggregateFunction.SUM, "ghost", null)))
                        .build()));
    }

    @Test
    void columnStatsComputesMinMaxDistinctAndNullFraction() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "a"));
        rs.insert(users, new Row(new RowKey(4), new Object[]{4, null}));

        ColumnStats nameStats = rs.columnStats(users, "name");
        assertEquals("a", nameStats.min());
        assertEquals("b", nameStats.max());
        assertEquals(2L, nameStats.distinctCount());
        assertEquals(0.25, nameStats.nullFraction());

        ColumnStats idStats = rs.columnStats(users, "id");
        assertEquals(1, idStats.min());
        assertEquals(4, idStats.max());
        assertEquals(4L, idStats.distinctCount());
        assertEquals(0.0, idStats.nullFraction());
    }

    @Test
    void columnStatsOnEmptyTableHasNullMinAndMax() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        ColumnStats stats = rs.columnStats(users, "name");
        assertEquals(null, stats.min());
        assertEquals(null, stats.max());
        assertEquals(0L, stats.distinctCount());
        assertEquals(0.0, stats.nullFraction());
    }

    @Test
    void columnStatsRejectsUnknownColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class, () -> rs.columnStats(users, "ghost"));
    }

    @Test
    void joinMatchesRowsOnSharedColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        TableId profiles = new TableId("profiles");
        Schema profilesSchema = new Schema(
                List.of(new Column("id", ColumnType.INT), new Column("city", ColumnType.STRING)), 0, 0);
        rs.createTable(users, usersSchema);
        rs.createTable(profiles, profilesSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        rs.insert(profiles, new Row(new RowKey(1), new Object[]{1, "NY"}));
        rs.insert(profiles, new Row(new RowKey(3), new Object[]{3, "LA"}));

        List<Integer> matched = new ArrayList<>();
        try (JoinedRowCursor c = rs.join(JoinSpecification.builder(users, profiles, "id")
                .sort(List.of(SortKey.asc("id")))
                .build())) {
            while (c.next()) {
                assertEquals(c.left().key(), c.right().key());
                matched.add((Integer) c.left().values()[0]);
            }
        }
        assertEquals(List.of(1, 3), matched);
    }

    @Test
    void joinAppliesFilterAndSortToLeftRows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        TableId profiles = new TableId("profiles");
        Schema profilesSchema = new Schema(
                List.of(new Column("id", ColumnType.INT), new Column("city", ColumnType.STRING)), 0, 0);
        rs.createTable(users, usersSchema);
        rs.createTable(profiles, profilesSchema);
        rs.insert(users, row(1, "a"));
        rs.insert(users, row(2, "b"));
        rs.insert(users, row(3, "c"));
        rs.insert(profiles, new Row(new RowKey(1), new Object[]{1, "NY"}));
        rs.insert(profiles, new Row(new RowKey(2), new Object[]{2, "SF"}));
        rs.insert(profiles, new Row(new RowKey(3), new Object[]{3, "LA"}));

        List<Integer> matched = new ArrayList<>();
        try (JoinedRowCursor c = rs.join(JoinSpecification.builder(users, profiles, "id")
                .filter(l -> ((Integer) l.values()[0]) >= 2)
                .sort(List.of(SortKey.desc("id")))
                .build())) {
            while (c.next()) matched.add((Integer) c.left().values()[0]);
        }
        assertEquals(List.of(3, 2), matched);
    }

    @Test
    void joinRejectsUnknownJoinColumn() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        rs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> rs.join(JoinSpecification.builder(users, users, "ghost").build()));
    }

    @Test
    void concurrentInsertsOfDistinctKeysAllVisible() throws InterruptedException {
        InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
        rs.createTable(users, usersSchema);

        int n = 200;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch latch = new CountDownLatch(n);
        try {
            for (int i = 1; i <= n; i++) {
                int id = i;
                pool.submit(() -> {
                    rs.insert(users, row(id, "name-" + id));
                    latch.countDown();
                });
            }
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdown();
        }
        assertEquals(n, rs.estimateRowCount(users));
        for (int i = 1; i <= n; i++) {
            assertEquals("name-" + i, rs.get(users, new RowKey(i)).orElseThrow().values()[1]);
        }
    }

    private Row row(int id, String name) {
        return new Row(new RowKey(id), new Object[]{id, name});
    }

    private static <T> List<T> toList(Iterable<T> it) {
        List<T> out = new ArrayList<>();
        it.forEach(out::add);
        return out;
    }
}

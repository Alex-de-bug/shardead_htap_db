package com.example.dbapp.storage.colstore.impl;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.AggregateFunction;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SegmentId;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DiskColumnStoreTest {

    @TempDir
    Path dataDir;

    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0,
            0
    );

    @Test
    void createdTableIsListedAndSchemaResolves() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertTrue(toList(cs.tables()).contains(users));
        assertEquals(usersSchema, cs.schema(users));
    }

    @Test
    void unknownTableThrows() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        assertThrows(IllegalArgumentException.class, () -> cs.schema(users));
    }

    @Test
    void emptyTableHasZeroRows() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertEquals(0L, cs.estimateRowCount(users));
    }

    @Test
    void getOnEmptyTableReturnsEmpty() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertTrue(cs.get(users, new RowKey(1)).isEmpty());
    }

    @Test
    void scanOfEmptyTableReturnsEmptyCursor() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        try (RowCursor c = cs.scan(ScanSpecification.builder(users).build())) {
            assertFalse(c.next());
        }
    }

    @Test
    void dropTableRemovesFromCatalog() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.dropTable(users);
        assertFalse(toList(cs.tables()).contains(users));
        assertThrows(IllegalArgumentException.class, () -> cs.schema(users));
    }

    @Test
    void appendSegmentReturnsMonotonicSegmentId() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        SegmentId first = cs.appendSegment(users, cursorOf(row(1, "a")));
        SegmentId second = cs.appendSegment(users, cursorOf(row(2, "b")));
        assertEquals(1L, first.value());
        assertEquals(2L, second.value());
    }

    @Test
    void getByKeyAfterAppendSegment() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "alice"), row(2, "bob"), row(3, "carl")));
        assertEquals("bob", cs.get(users, new RowKey(2)).orElseThrow().values()[1]);
    }

    @Test
    void getMissingKeyReturnsEmpty() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a")));
        assertTrue(cs.get(users, new RowKey(999)).isEmpty());
    }

    @Test
    void estimateRowCountReflectsAppendedSegments() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b")));
        cs.appendSegment(users, cursorOf(row(3, "c")));
        assertEquals(3L, cs.estimateRowCount(users));
    }

    @Test
    void scanReturnsAllRowsAcrossSegments() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b")));
        cs.appendSegment(users, cursorOf(row(3, "c")));
        List<Integer> ids = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users).build())) {
            while (c.next()) ids.add((Integer) c.row().key().value());
        }
        assertEquals(List.of(1, 2, 3), ids);
    }

    @Test
    void scanAppliesFilter() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "c")));
        List<Integer> ids = new ArrayList<>();
        try (RowCursor c = cs.scan(
                ScanSpecification.builder(users).filter(r -> ((Integer) r.key().value()) >= 2).build())) {
            while (c.next()) ids.add((Integer) c.row().key().value());
        }
        assertEquals(List.of(2, 3), ids);
    }

    @Test
    void scanAppliesProjectionInGivenOrder() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b")));
        List<Object[]> seen = new ArrayList<>();
        try (RowCursor c = cs.scan(
                ScanSpecification.builder(users).projection(List.of("name", "id")).build())) {
            while (c.next()) seen.add(c.row().values());
        }
        assertEquals(2, seen.size());
        assertArrayEquals(new Object[]{"a", 1}, seen.get(0));
        assertArrayEquals(new Object[]{"b", 2}, seen.get(1));
    }

    @Test
    void scanSortsRowsBySortKey() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "c"), row(2, "a"), row(3, "b")));
        List<Object> names = new ArrayList<>();
        try (RowCursor c = cs.scan(
                ScanSpecification.builder(users).sort(List.of(SortKey.asc("name"))).build())) {
            while (c.next()) names.add(c.row().values()[1]);
        }
        assertEquals(List.of("a", "b", "c"), names);
    }

    @Test
    void scanSortsBeforeProjection() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "c")));
        List<Object> names = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users)
                .sort(List.of(SortKey.desc("id")))
                .projection(List.of("name"))
                .build())) {
            while (c.next()) names.add(c.row().values()[0]);
        }
        assertEquals(List.of("c", "b", "a"), names);
    }

    @Test
    void scanRejectsUnknownProjectionColumn() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> cs.scan(ScanSpecification.builder(users).projection(List.of("ghost")).build()));
    }

    @Test
    void scanRejectsUnknownSortColumn() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> cs.scan(ScanSpecification.builder(users).sort(List.of(SortKey.asc("ghost"))).build()));
    }

    @Test
    void scanComputesCountStarWithoutGroupBy() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "c")));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(Aggregate.countStar(null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{3L}, rows.get(0));
    }

    @Test
    void scanGroupsByColumnAndComputesSum() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "a"), row(3, "b")));
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users)
                .groupBy(List.of("name"))
                .aggregates(List.of(new Aggregate(AggregateFunction.SUM, "id", null)))
                .sort(List.of(SortKey.asc("name")))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{"a", 3L}, rows.get(0));
        assertArrayEquals(new Object[]{"b", 3L}, rows.get(1));
    }

    @Test
    void scanCountOnEmptyTableReturnsZeroRow() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        List<Object[]> rows = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users)
                .aggregates(List.of(Aggregate.countStar(null)))
                .build())) {
            while (c.next()) rows.add(c.row().values());
        }
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{0L}, rows.get(0));
    }

    @Test
    void scanRejectsUnknownAggregateColumn() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> cs.scan(ScanSpecification.builder(users)
                        .aggregates(List.of(new Aggregate(AggregateFunction.SUM, "ghost", null)))
                        .build()));
    }

    @Test
    void columnStatsComputesOverVisibleRows() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "a")));
        cs.tombstone(users, new RowKey(2));

        ColumnStats nameStats = cs.columnStats(users, "name");
        assertEquals("a", nameStats.min());
        assertEquals("a", nameStats.max());
        assertEquals(1L, nameStats.distinctCount());
        assertEquals(0.0, nameStats.nullFraction());

        ColumnStats idStats = cs.columnStats(users, "id");
        assertEquals(1, idStats.min());
        assertEquals(3, idStats.max());
        assertEquals(2L, idStats.distinctCount());
    }

    @Test
    void columnStatsOnEmptyTableHasNullMinAndMax() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        ColumnStats stats = cs.columnStats(users, "name");
        assertEquals(null, stats.min());
        assertEquals(null, stats.max());
        assertEquals(0L, stats.distinctCount());
        assertEquals(0.0, stats.nullFraction());
    }

    @Test
    void columnStatsRejectsUnknownColumn() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class, () -> cs.columnStats(users, "ghost"));
    }

    @Test
    void joinMatchesRowsAndHonorsTombstones() {
        TableId profiles = new TableId("profiles");
        Schema profilesSchema = new Schema(
                List.of(new Column("id", ColumnType.INT), new Column("city", ColumnType.STRING)), 0, 0);
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.createTable(profiles, profilesSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "c")));
        cs.appendSegment(profiles, cursorOf(
                new Row(new RowKey(1), new Object[]{1, "NY"}),
                new Row(new RowKey(2), new Object[]{2, "SF"}),
                new Row(new RowKey(3), new Object[]{3, "LA"})));
        cs.tombstone(profiles, new RowKey(2));

        List<Integer> matched = new ArrayList<>();
        try (JoinedRowCursor c = cs.join(JoinSpecification.builder(users, profiles, "id")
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
    void joinRejectsUnknownJoinColumn() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        assertThrows(IllegalArgumentException.class,
                () -> cs.join(JoinSpecification.builder(users, users, "ghost").build()));
    }

    @Test
    void tombstoneHidesKeyFromGet() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "alice"), row(2, "bob")));
        cs.tombstone(users, new RowKey(1));
        assertTrue(cs.get(users, new RowKey(1)).isEmpty());
        assertEquals("bob", cs.get(users, new RowKey(2)).orElseThrow().values()[1]);
    }

    @Test
    void tombstoneHidesKeyFromScan() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b"), row(3, "c")));
        cs.tombstone(users, new RowKey(2));
        List<Integer> ids = new ArrayList<>();
        try (RowCursor c = cs.scan(ScanSpecification.builder(users).build())) {
            while (c.next()) ids.add((Integer) c.row().key().value());
        }
        assertEquals(List.of(1, 3), ids);
    }

    @Test
    void tombstoneOnMissingKeyIsNoop() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a")));
        cs.tombstone(users, new RowKey(999));
        assertEquals("a", cs.get(users, new RowKey(1)).orElseThrow().values()[1]);
    }

    @Test
    void estimateRowCountIgnoresTombstones() {
        DiskColumnStore cs = new DiskColumnStore(dataDir);
        cs.createTable(users, usersSchema);
        cs.appendSegment(users, cursorOf(row(1, "a"), row(2, "b")));
        cs.tombstone(users, new RowKey(1));
        assertEquals(2L, cs.estimateRowCount(users),
                "estimate approximate — tombstones из счётчика не вычитаются");
    }

    @Test
    void schemaPersistsAcrossReopen() {
        new DiskColumnStore(dataDir).createTable(users, usersSchema);
        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        assertEquals(usersSchema, reopened.schema(users));
        assertTrue(toList(reopened.tables()).contains(users));
    }

    @Test
    void segmentDataPersistsAcrossReopen() {
        DiskColumnStore first = new DiskColumnStore(dataDir);
        first.createTable(users, usersSchema);
        first.appendSegment(users, cursorOf(row(1, "alice"), row(2, "bob")));

        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        assertEquals("alice", reopened.get(users, new RowKey(1)).orElseThrow().values()[1]);
        assertEquals(2L, reopened.estimateRowCount(users));
    }

    @Test
    void segmentCounterContinuesAcrossReopen() {
        DiskColumnStore first = new DiskColumnStore(dataDir);
        first.createTable(users, usersSchema);
        SegmentId firstId = first.appendSegment(users, cursorOf(row(1, "a")));

        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        SegmentId secondId = reopened.appendSegment(users, cursorOf(row(2, "b")));
        assertEquals(firstId.value() + 1, secondId.value());
    }

    @Test
    void tombstonePersistsAcrossReopen() {
        DiskColumnStore first = new DiskColumnStore(dataDir);
        first.createTable(users, usersSchema);
        first.appendSegment(users, cursorOf(row(1, "alice"), row(2, "bob")));
        first.tombstone(users, new RowKey(1));

        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        assertTrue(reopened.get(users, new RowKey(1)).isEmpty());
        assertEquals("bob", reopened.get(users, new RowKey(2)).orElseThrow().values()[1]);
    }

    @Test
    void dropTableRemovesDataFromDisk() {
        DiskColumnStore first = new DiskColumnStore(dataDir);
        first.createTable(users, usersSchema);
        first.appendSegment(users, cursorOf(row(1, "a")));
        first.dropTable(users);

        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        assertFalse(toList(reopened.tables()).contains(users));
        assertThrows(IllegalArgumentException.class, () -> reopened.schema(users));
    }

    @Test
    void multipleTablesRecoverIndependently() {
        TableId orders = new TableId("orders");
        Schema ordersSchema = new Schema(
                List.of(new Column("id", ColumnType.LONG), new Column("amount", ColumnType.INT)), 0, 0);
        DiskColumnStore first = new DiskColumnStore(dataDir);
        first.createTable(users, usersSchema);
        first.createTable(orders, ordersSchema);
        first.appendSegment(users, cursorOf(row(1, "u")));

        DiskColumnStore reopened = new DiskColumnStore(dataDir);
        assertEquals(usersSchema, reopened.schema(users));
        assertEquals(ordersSchema, reopened.schema(orders));
        assertEquals(1L, reopened.estimateRowCount(users));
        assertEquals(0L, reopened.estimateRowCount(orders));
    }

    private Row row(int id, String name) {
        return new Row(new RowKey(id), new Object[]{id, name});
    }

    private RowCursor cursorOf(Row... rows) {
        Iterator<Row> it = List.of(rows).iterator();
        return new RowCursor() {
            Row cur;
            @Override public boolean next() { if (it.hasNext()) { cur = it.next(); return true; } cur = null; return false; }
            @Override public Row row() { return cur; }
            @Override public void close() {}
        };
    }

    private static <T> java.util.List<T> toList(Iterable<T> it) {
        java.util.List<T> out = new java.util.ArrayList<>();
        it.forEach(out::add);
        return out;
    }
}

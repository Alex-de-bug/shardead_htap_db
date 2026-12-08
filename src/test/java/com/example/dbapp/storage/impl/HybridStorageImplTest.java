package com.example.dbapp.storage.impl;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.AggregateFunction;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.spill.impl.SpillWorkerImpl;
import com.example.dbapp.storage.spill.impl.WatermarkSpillPolicy;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.Snapshot;
import com.example.dbapp.txn.TxnStatus;
import com.example.dbapp.txn.impl.InMemoryClog;
import com.example.dbapp.txn.impl.MvccTxnManager;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HybridStorageImplTest {

    @TempDir
    Path tempDir;

    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0);

    @Test
    void createTableAppearsInBothLayers() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            assertEquals(usersSchema, h.hs.schema(users));
            assertEquals(usersSchema, h.rs.schema(users), "rowstore знает схему");
            assertEquals(usersSchema, h.cs.schema(users), "columnstore знает схему");
        }
    }

    @Test
    void unknownTableThrows() {
        try (Harness h = Harness.open(tempDir)) {
            assertThrows(IllegalArgumentException.class, () -> h.hs.schema(users));
        }
    }

    @Test
    void insertVisibleViaGet() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            assertEquals("alice", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
        }
    }

    @Test
    void duplicateInsertThrowsAndReinsertAfterDeleteWorks() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            assertThrows(IllegalStateException.class, () -> h.hs.insert(users, row(1, "bob")));

            h.hs.delete(users, new RowKey(1));
            h.hs.insert(users, row(1, "new"));
            assertEquals("new", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
        }
    }

    @Test
    void insertEndsUpInRowstoreNotColumnStore() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            assertTrue(h.rs.get(users, new RowKey(1)).isPresent(), "строка в rowstore после drain");
            assertEquals(0L, h.cs.estimateRowCount(users), "column store не трогаем до spill");
        }
    }

    @Test
    void insertWritesDataChangeAndCommitBoundaryToWal() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));

            boolean hasDataChange = false, hasCommit = false;
            try (WalEntryCursor c = h.wal.replay()) {
                while (c.next()) {
                    WalRecord r = c.entry().record();
                    if (r instanceof WalRecord.DataChange) hasDataChange = true;
                    if (r instanceof WalRecord.TxnBoundary tb && tb.status() == TxnStatus.COMMITTED) hasCommit = true;
                }
            }
            assertTrue(hasDataChange, "WAL содержит DataChange");
            assertTrue(hasCommit, "WAL содержит TxnBoundary COMMITTED");
        }
    }

    @Test
    void estimateRowCountSumsBothLayers() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "a"));
            h.hs.insert(users, row(2, "b"));
            // приготовим "уже спиллнутое" через прямой appendSegment
            h.cs.appendSegment(users, cursorOf(row(100, "cold")));
            assertEquals(3L, h.hs.estimateRowCount(users));
        }
    }

    @Test
    void columnStatsMergesRowstoreAndColumnStore() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "a"));
            h.hs.insert(users, row(2, "b"));
            h.cs.appendSegment(users, cursorOf(row(3, "c"), row(4, "d")));

            ColumnStats stats = h.hs.columnStats(users, "id");
            assertEquals(1, stats.min());
            assertEquals(4, stats.max());
            assertEquals(4L, stats.distinctCount());
            assertEquals(0.0, stats.nullFraction());
        }
    }

    @Test
    void columnStatsOnEmptyHybridStorageHasNullMinMax() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            ColumnStats stats = h.hs.columnStats(users, "name");
            assertEquals(null, stats.min());
            assertEquals(null, stats.max());
            assertEquals(0L, stats.distinctCount());
        }
    }

    @Test
    void getFallsBackToColumnStoreWhenRowstoreMissesKey() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            // симулируем ситуацию "строка уже на диске, в rowstore её нет"
            h.cs.appendSegment(users, cursorOf(row(1, "cold")));
            assertEquals("cold", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
        }
    }

    @Test
    void tablesIncludeCreatedTable() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            List<TableId> list = new ArrayList<>();
            h.hs.tables().forEach(list::add);
            assertTrue(list.contains(users));
        }
    }

    @Test
    void dropTableRemovesFromBothLayers() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "a"));
            h.hs.dropTable(users);
            assertThrows(IllegalArgumentException.class, () -> h.hs.schema(users));
            assertThrows(IllegalArgumentException.class, () -> h.rs.schema(users));
            assertThrows(IllegalArgumentException.class, () -> h.cs.schema(users));
        }
    }

    @Test
    void insertBelowWatermarkKeepsRowsInRowstore() {
        try (Harness h = Harness.open(tempDir, 1024L * 1024, 0.9)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "a"));
            h.hs.insert(users, row(2, "b"));
            assertEquals(2L, h.rs.estimateRowCount(users));
            assertEquals(0L, h.cs.estimateRowCount(users), "spill не триггерился ниже watermark");
        }
    }

    @Test
    void insertAboveWatermarkTriggersSpillToColumnStore() {
        // крошечный лимит → первая же запись перешагнёт любой watermark > 0
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            h.hs.insert(users, row(2, "bob"));
            assertEquals(0L, h.rs.estimateRowCount(users), "rowstore опустошён после spill");
            assertTrue(h.cs.estimateRowCount(users) >= 1, "строки уехали в column store");
        }
    }

    @Test
    void scanUnionsLayersAndRowstoreWinsForDuplicateKey() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "fresh"));
            h.cs.appendSegment(users, cursorOf(row(1, "stale"), row(2, "cold")));

            Map<Integer, String> seen = new HashMap<>();
            try (RowCursor c = h.hs.scan(ScanSpecification.builder(users).build())) {
                while (c.next()) {
                    Row r = c.row();
                    seen.put((Integer) r.key().value(), (String) r.values()[1]);
                }
            }
            assertEquals(2, seen.size(), "дубликат ключа не должен удваиваться");
            assertEquals("fresh", seen.get(1), "rowstore побеждает colstore");
            assertEquals("cold", seen.get(2));
        }
    }

    @Test
    void scanAppliesProjectionSortAndAggregatesAcrossLayers() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "b"));
            h.cs.appendSegment(users, cursorOf(row(2, "a"), row(3, "c")));

            List<Object> names = new ArrayList<>();
            try (RowCursor c = h.hs.scan(ScanSpecification.builder(users)
                    .projection(List.of("name"))
                    .sort(List.of(SortKey.asc("name")))
                    .build())) {
                while (c.next()) names.add(c.row().values()[0]);
            }
            assertEquals(List.of("a", "b", "c"), names);

            try (RowCursor c = h.hs.scan(ScanSpecification.builder(users)
                    .aggregates(List.of(Aggregate.countStar(null)))
                    .build())) {
                assertTrue(c.next());
                assertEquals(3L, c.row().values()[0]);
            }
        }
    }

    @Test
    void joinUnionsRowsFromBothLayers() {
        TableId profiles = new TableId("profiles");
        Schema profilesSchema = new Schema(
                List.of(new Column("id", ColumnType.INT), new Column("city", ColumnType.STRING)), 0, 0);
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.createTable(profiles, profilesSchema);
            h.hs.insert(users, row(1, "a"));
            h.hs.insert(profiles, new Row(new RowKey(1), new Object[]{1, "NY"}));
            h.cs.appendSegment(users, cursorOf(row(2, "b")));
            h.cs.appendSegment(profiles, cursorOf(new Row(new RowKey(2), new Object[]{2, "SF"})));

            List<Integer> matched = new ArrayList<>();
            try (JoinedRowCursor c = h.hs.join(JoinSpecification.builder(users, profiles, "id")
                    .sort(List.of(SortKey.asc("id")))
                    .build())) {
                while (c.next()) matched.add((Integer) c.left().values()[0]);
            }
            assertEquals(List.of(1, 2), matched);
        }
    }

    @Test
    void getFindsRowAfterSpill() {
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            h.hs.insert(users, row(2, "bob"));
            // обе уехали в cs — hs.get должен их найти через fallback
            assertEquals("alice", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
            assertEquals("bob", h.hs.get(users, new RowKey(2)).orElseThrow().values()[1]);
        }
    }

    @Test
    void walContainsSpillMarkAfterSpill() {
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "a"));

            boolean hasSpillMark = false;
            try (WalEntryCursor c = h.wal.replay()) {
                while (c.next()) {
                    if (c.entry().record() instanceof WalRecord.SpillMark) {
                        hasSpillMark = true;
                        break;
                    }
                }
            }
            assertTrue(hasSpillMark, "WAL содержит SpillMark после авто-spill");
        }
    }

    @Test
    void snapshotSeesVersionBeforeUpdate() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "old"));
            Snapshot before = h.tm.snapshot(h.tm.begin(IsolationLevel.READ_COMMITTED));

            h.hs.update(users, row(1, "new"));

            assertEquals("old", h.hs.get(users, new RowKey(1), before).orElseThrow().values()[1]);
            assertEquals("new", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);

            List<Object> old = new ArrayList<>();
            try (RowCursor c = h.hs.scan(ScanSpecification.builder(users)
                    .snapshot(before)
                    .projection(List.of("name"))
                    .build())) {
                while (c.next()) old.add(c.row().values()[0]);
            }
            assertEquals(List.of("old"), old);
        }
    }

    @Test
    void updateExistingRowReplacesValue() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            h.hs.update(users, row(1, "ALICE"));
            assertEquals("ALICE", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
        }
    }

    @Test
    void updateColdKeyGivesNewValueViaGet() {
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice")); // авто-spill — старая версия уехала в cs

            h.hs.update(users, row(1, "ALICE"));

            // публичный контракт: hs.get возвращает новую версию независимо от
            // того, где она физически (при малом лимите load back тоже спиллится обратно)
            assertEquals("ALICE", h.hs.get(users, new RowKey(1)).orElseThrow().values()[1]);
        }
    }

    @Test
    void updateColdKeyTombstonesOriginalInColumnStore() {
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));

            h.hs.update(users, row(1, "ALICE"));

            // в cs теперь либо (а) tombstone старой + новый сегмент с "ALICE",
            // либо (б) tombstone + ничего. В любом случае cs.get(1) должен отдать
            // только актуальную версию, старая "alice" невидна.
            Row seen = h.cs.get(users, new RowKey(1)).orElse(null);
            assertFalse(seen != null && "alice".equals(seen.values()[1]),
                    "старая версия 'alice' не должна выходить из cs");
        }
    }

    @Test
    void updateUnknownKeyThrows() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            assertThrows(IllegalStateException.class, () -> h.hs.update(users, row(99, "x")));
        }
    }

    @Test
    void deleteExistingRowRemovesIt() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice"));
            h.hs.delete(users, new RowKey(1));
            assertTrue(h.hs.get(users, new RowKey(1)).isEmpty());
        }
    }

    @Test
    void deleteColdKeyWritesTombstoneToColumnStore() {
        try (Harness h = Harness.open(tempDir, 16L, 0.5)) {
            h.hs.createTable(users, usersSchema);
            h.hs.insert(users, row(1, "alice")); // авто-spill
            assertEquals(0L, h.rs.estimateRowCount(users));

            h.hs.delete(users, new RowKey(1));

            assertTrue(h.cs.get(users, new RowKey(1)).isEmpty(), "cs отдаёт empty из-за tombstone");
            assertTrue(h.hs.get(users, new RowKey(1)).isEmpty(), "ни rs, ни cs не возвращают строку");
        }
    }

    @Test
    void deleteUnknownKeyThrows() {
        try (Harness h = Harness.open(tempDir)) {
            h.hs.createTable(users, usersSchema);
            assertThrows(IllegalStateException.class, () -> h.hs.delete(users, new RowKey(99)));
        }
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

    private static final class Harness implements AutoCloseable {
        final InMemoryRowStore rs;
        final DiskColumnStore cs;
        final InMemorySharedBuffer buffer;
        final FileWal wal;
        final InMemoryClog clog;
        final MvccTxnManager tm;
        final HybridStorage hs;

        private Harness(InMemoryRowStore rs, DiskColumnStore cs, InMemorySharedBuffer buffer,
                        FileWal wal, InMemoryClog clog, MvccTxnManager tm, HybridStorage hs) {
            this.rs = rs; this.cs = cs; this.buffer = buffer;
            this.wal = wal; this.clog = clog; this.tm = tm; this.hs = hs;
        }

        static Harness open(Path dir) {
            return open(dir, 1024L * 1024, 1.0); // large limit, policy never fires
        }

        static Harness open(Path dir, long rowstoreLimit, double spillThreshold) {
            InMemoryRowStore rs = new InMemoryRowStore(rowstoreLimit);
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            FileWal wal = new FileWal(dir.resolve("wal.log"));
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            WatermarkSpillPolicy policy = new WatermarkSpillPolicy(spillThreshold);
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            HybridStorage hs = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog, policy, worker);
            return new Harness(rs, cs, buffer, wal, clog, tm, hs);
        }

        @Override public void close() { wal.close(); }
    }
}

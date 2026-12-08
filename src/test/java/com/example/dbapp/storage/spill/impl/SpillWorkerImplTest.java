package com.example.dbapp.storage.spill.impl;

import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.wal.WalEntry;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.impl.FileWal;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SpillWorkerImplTest {

    @TempDir
    Path tempDir;

    private final TableId users = new TableId("users");
    private final TableId orders = new TableId("orders");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0);
    private final Schema ordersSchema = new Schema(
            List.of(new Column("id", ColumnType.LONG), new Column("sum", ColumnType.INT)),
            0, 0);

    @Test
    void spillOfEmptyTableIsNoop() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        DiskColumnStore cs = new DiskColumnStore(tempDir.resolve("col"));
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            rs.createTable(users, usersSchema);
            cs.createTable(users, usersSchema);

            worker.spill(users);

            assertEquals(0L, cs.estimateRowCount(users), "сегмент не создавался");
            try (WalEntryCursor c = wal.replay()) {
                assertFalse(c.next(), "WAL пуст — SpillMark не писали");
            }
        }
    }

    @Test
    void spillTransfersRowsAndWritesSpillMark() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        DiskColumnStore cs = new DiskColumnStore(tempDir.resolve("col"));
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            rs.createTable(users, usersSchema);
            cs.createTable(users, usersSchema);
            rs.insert(users, row(1, "alice"));
            rs.insert(users, row(2, "bob"));

            worker.spill(users);

            assertEquals(0L, rs.estimateRowCount(users), "rowstore пуст после spill");
            assertEquals(2L, cs.estimateRowCount(users), "сегмент содержит обе строки");
            assertEquals("alice", cs.get(users, new RowKey(1)).orElseThrow().values()[1]);

            try (WalEntryCursor c = wal.replay()) {
                assertTrue(c.next());
                WalEntry e = c.entry();
                WalRecord.SpillMark sm = assertInstanceOf(WalRecord.SpillMark.class, e.record());
                assertEquals(users, sm.table());
                assertEquals(1L, sm.segment().value());
                assertFalse(c.next());
            }
        }
    }

    @Test
    void spillAllProcessesEveryTable() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        DiskColumnStore cs = new DiskColumnStore(tempDir.resolve("col"));
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            rs.createTable(users, usersSchema);
            cs.createTable(users, usersSchema);
            rs.createTable(orders, ordersSchema);
            cs.createTable(orders, ordersSchema);
            rs.insert(users, row(1, "u1"));
            rs.insert(orders, new Row(new RowKey(100L), new Object[]{100L, 42}));

            worker.spillAll();

            assertEquals(1L, cs.estimateRowCount(users));
            assertEquals(1L, cs.estimateRowCount(orders));
            assertEquals(0L, rs.estimateRowCount(users));
            assertEquals(0L, rs.estimateRowCount(orders));
        }
    }

    @Test
    void spillUnknownTableThrows() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        DiskColumnStore cs = new DiskColumnStore(tempDir.resolve("col"));
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            assertThrows(IllegalArgumentException.class, () -> worker.spill(users));
        }
    }

    @Test
    void multipleSpillsProduceMultipleSegmentsAndMarks() {
        InMemoryRowStore rs = new InMemoryRowStore(1024);
        DiskColumnStore cs = new DiskColumnStore(tempDir.resolve("col"));
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            SpillWorkerImpl worker = new SpillWorkerImpl(rs, cs, wal, rs);
            rs.createTable(users, usersSchema);
            cs.createTable(users, usersSchema);

            rs.insert(users, row(1, "a"));
            worker.spill(users);
            rs.insert(users, row(2, "b"));
            worker.spill(users);

            assertEquals(2L, cs.estimateRowCount(users));

            try (WalEntryCursor c = wal.replay()) {
                assertTrue(c.next());
                assertEquals(1L, ((WalRecord.SpillMark) c.entry().record()).segment().value());
                assertTrue(c.next());
                assertEquals(2L, ((WalRecord.SpillMark) c.entry().record()).segment().value());
                assertFalse(c.next());
            }
        }
    }

    private Row row(int id, String name) {
        return new Row(new RowKey(id), new Object[]{id, name});
    }
}

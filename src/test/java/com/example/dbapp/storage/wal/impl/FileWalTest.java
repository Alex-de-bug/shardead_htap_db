package com.example.dbapp.storage.wal.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.SegmentId;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.wal.WalEntry;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.txn.TxnStatus;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileWalTest {

    @TempDir
    Path tempDir;

    @Test
    void appendAndReplayOneDataChange() {
        Path logFile = tempDir.resolve("wal.log");

        long lsn;
        try (FileWal wal = new FileWal(logFile)) {
            lsn = wal.append(new WalRecord.DataChange(sampleInsert(42, "alice", 30)));
            wal.fsync();
        }
        assertEquals(1L, lsn);

        try (FileWal wal = new FileWal(logFile);
             WalEntryCursor cursor = wal.replay()) {
            assertTrue(cursor.next());
            WalEntry entry = cursor.entry();
            assertEquals(1L, entry.lsn());
            WalRecord.DataChange dc = assertInstanceOf(WalRecord.DataChange.class, entry.record());
            assertEquals(Op.INSERT, dc.mutation().op());
            assertEquals("users", dc.mutation().table().name());
            assertEquals(42, dc.mutation().key().value());
            assertFalse(cursor.next());
        }
    }

    @Test
    void appendsHaveMonotonicLsnAndReplayOrderPreserved() {
        Path logFile = tempDir.resolve("wal.log");

        try (FileWal wal = new FileWal(logFile)) {
            long a = wal.append(new WalRecord.DataChange(sampleInsert(1, "a", 10)));
            long b = wal.append(new WalRecord.DataChange(sampleInsert(2, "b", 20)));
            long c = wal.append(new WalRecord.DataChange(sampleInsert(3, "c", 30)));
            wal.fsync();
            assertEquals(1L, a);
            assertEquals(2L, b);
            assertEquals(3L, c);
        }

        try (FileWal wal = new FileWal(logFile);
             WalEntryCursor cursor = wal.replay()) {
            long prev = 0;
            int seen = 0;
            while (cursor.next()) {
                assertTrue(cursor.entry().lsn() > prev);
                prev = cursor.entry().lsn();
                seen++;
            }
            assertEquals(3, seen);
        }
    }

    @Test
    void durabilityAcrossReopen() {
        Path logFile = tempDir.resolve("wal.log");

        try (FileWal wal = new FileWal(logFile)) {
            wal.append(new WalRecord.DataChange(sampleInsert(7, "x", 1)));
            wal.fsync();
        }
        try (FileWal wal = new FileWal(logFile)) {
            long lsn = wal.append(new WalRecord.DataChange(sampleInsert(8, "y", 2)));
            wal.fsync();
            assertEquals(2L, lsn, "lsn должен продолжиться с 2");
        }
        try (FileWal wal = new FileWal(logFile);
             WalEntryCursor cursor = wal.replay()) {
            assertTrue(cursor.next());
            assertEquals(1L, cursor.entry().lsn());
            assertTrue(cursor.next());
            assertEquals(2L, cursor.entry().lsn());
            assertFalse(cursor.next());
        }
    }

    @Test
    void roundTripOfAllWalRecordKinds() {
        Path logFile = tempDir.resolve("wal.log");

        try (FileWal wal = new FileWal(logFile)) {
            wal.append(new WalRecord.DataChange(sampleInsert(1, "a", 10)));
            wal.append(new WalRecord.TxnBoundary(new TxnId(99), TxnStatus.COMMITTED));
            wal.append(new WalRecord.SpillMark(new TableId("users"), new SegmentId(5)));
            wal.fsync();
        }

        try (FileWal wal = new FileWal(logFile);
             WalEntryCursor cursor = wal.replay()) {
            assertTrue(cursor.next());
            assertInstanceOf(WalRecord.DataChange.class, cursor.entry().record());

            assertTrue(cursor.next());
            WalRecord.TxnBoundary tb = assertInstanceOf(WalRecord.TxnBoundary.class, cursor.entry().record());
            assertEquals(99L, tb.xid().value());
            assertEquals(TxnStatus.COMMITTED, tb.status());

            assertTrue(cursor.next());
            WalRecord.SpillMark sm = assertInstanceOf(WalRecord.SpillMark.class, cursor.entry().record());
            assertEquals("users", sm.table().name());
            assertEquals(5L, sm.segment().value());

            assertFalse(cursor.next());
        }
    }

    @Test
    void replayFromSkipsEarlierEntries() {
        Path logFile = tempDir.resolve("wal.log");

        try (FileWal wal = new FileWal(logFile)) {
            wal.append(new WalRecord.DataChange(sampleInsert(1, "a", 10)));
            wal.append(new WalRecord.DataChange(sampleInsert(2, "b", 20)));
            wal.append(new WalRecord.DataChange(sampleInsert(3, "c", 30)));
            wal.fsync();
        }

        try (FileWal wal = new FileWal(logFile);
             WalEntryCursor cursor = wal.replayFrom(2L)) {
            assertTrue(cursor.next());
            assertEquals(2L, cursor.entry().lsn());
            assertTrue(cursor.next());
            assertEquals(3L, cursor.entry().lsn());
            assertFalse(cursor.next());
        }
    }

    @Test
    void cursorDiscipline() {
        Path logFile = tempDir.resolve("wal.log");
        try (FileWal wal = new FileWal(logFile)) {
            wal.append(new WalRecord.DataChange(sampleInsert(1, "a", 1)));
            wal.fsync();
        }

        try (FileWal wal = new FileWal(logFile)) {
            WalEntryCursor cursor = wal.replay();

            assertThrows(IllegalStateException.class, cursor::entry, "entry() до next() запрещён");

            assertTrue(cursor.next());
            assertFalse(cursor.next(), "после последней — false");

            cursor.close();
            cursor.close(); // идемпотентно

            assertThrows(IllegalStateException.class, cursor::next, "next() после close()");
            assertThrows(IllegalStateException.class, cursor::entry, "entry() после close()");
        }
    }

    private Mutation sampleInsert(int id, String name, int age) {
        return new Mutation(
                Op.INSERT,
                new TableId("users"),
                new RowKey(id),
                new Row(new RowKey(id), new Object[]{name, age}),
                null
        );
    }
}

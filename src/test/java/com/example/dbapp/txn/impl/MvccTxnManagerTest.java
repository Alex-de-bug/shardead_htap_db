package com.example.dbapp.txn.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.MutationCursor;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.wal.WalEntry;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.Snapshot;
import com.example.dbapp.txn.TxnContext;
import com.example.dbapp.txn.TxnStatus;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MvccTxnManagerTest {

    @TempDir
    Path tempDir;

    private final TableId users = new TableId("users");

    @Test
    void beginReturnsMonotonicUniqueXids() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            MvccTxnManager tm = newTm(wal);
            TxnContext a = tm.begin(IsolationLevel.READ_COMMITTED);
            TxnContext b = tm.begin(IsolationLevel.READ_COMMITTED);
            assertNotEquals(a.id(), b.id());
            assertTrue(b.id().value() > a.id().value());
        }
    }

    @Test
    void beginDoesNotWriteToWal() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            MvccTxnManager tm = newTm(wal);
            tm.begin(IsolationLevel.SERIALIZABLE);
            try (WalEntryCursor c = wal.replay()) {
                assertFalse(c.next(), "begin ничего в WAL не пишет");
            }
        }
    }

    @Test
    void commitWritesBoundaryAndMarksClog() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, new InMemorySharedBuffer(1024));
            TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);

            tm.commit(ctx);

            assertEquals(TxnStatus.COMMITTED, clog.status(ctx.id()));
            try (WalEntryCursor c = wal.replay()) {
                assertTrue(c.next());
                WalRecord.TxnBoundary tb = assertInstanceOf(WalRecord.TxnBoundary.class, c.entry().record());
                assertEquals(ctx.id(), tb.xid());
                assertEquals(TxnStatus.COMMITTED, tb.status());
                assertFalse(c.next());
            }
        }
    }

    @Test
    void abortWritesBoundaryMarksAbortedAndDiscardsBuffer() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            InMemoryClog clog = new InMemoryClog();
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024);
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);

            buffer.append(new Mutation(Op.INSERT, users, new RowKey(1),
                    new Row(new RowKey(1), new Object[]{1, "a"}), ctx.id()));
            long bytesBeforeAbort = buffer.bytesUsed();
            assertTrue(bytesBeforeAbort > 0);

            tm.abort(ctx);

            assertEquals(TxnStatus.ABORTED, clog.status(ctx.id()));
            assertEquals(0L, buffer.bytesUsed(), "buffer очищен от записей аборт-txn");

            try (WalEntryCursor c = wal.replay()) {
                assertTrue(c.next());
                WalRecord.TxnBoundary tb = assertInstanceOf(WalRecord.TxnBoundary.class, c.entry().record());
                assertEquals(TxnStatus.ABORTED, tb.status());
            }
        }
    }

    @Test
    void snapshotSeesCommittedButNotPendingOrAborted() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, new InMemorySharedBuffer(1024));

            TxnContext committed = tm.begin(IsolationLevel.READ_COMMITTED);
            TxnContext aborted = tm.begin(IsolationLevel.READ_COMMITTED);
            TxnContext pending = tm.begin(IsolationLevel.READ_COMMITTED);
            tm.commit(committed);
            tm.abort(aborted);

            TxnContext reader = tm.begin(IsolationLevel.READ_COMMITTED);
            Snapshot snap = tm.snapshot(reader);

            assertTrue(snap.isVisible(committed.id()));
            assertFalse(snap.isVisible(aborted.id()));
            assertFalse(snap.isVisible(pending.id()));
            assertTrue(snap.isVisible(null), "null xid (auto-commit) всегда виден");
        }
    }

    @Test
    void snapshotDoesNotSeeTransactionsCommittedAfterCapture() {
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, new InMemorySharedBuffer(1024));

            TxnContext early = tm.begin(IsolationLevel.READ_COMMITTED);
            tm.commit(early);
            Snapshot captured = tm.snapshot(tm.begin(IsolationLevel.READ_COMMITTED));

            TxnContext later = tm.begin(IsolationLevel.READ_COMMITTED);
            tm.commit(later);

            assertTrue(captured.isVisible(early.id()));
            assertFalse(captured.isVisible(later.id()),
                    "snapshot фиксирует committed set на момент capture");
            Snapshot fresh = tm.snapshot(tm.begin(IsolationLevel.READ_COMMITTED));
            assertTrue(fresh.isVisible(later.id()));
        }
    }

    @Test
    void commitAndAbortAreDurableAcrossWalReopen() {
        TxnContext committed, aborted;
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"))) {
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, new InMemorySharedBuffer(1024));
            committed = tm.begin(IsolationLevel.READ_COMMITTED);
            aborted = tm.begin(IsolationLevel.READ_COMMITTED);
            tm.commit(committed);
            tm.abort(aborted);
        }

        // reopen WAL and verify boundaries are there (replay would be used by recovery)
        try (FileWal wal = new FileWal(tempDir.resolve("wal.log"));
             WalEntryCursor c = wal.replay()) {
            int boundaries = 0;
            TxnId lastXid = null;
            TxnStatus lastStatus = null;
            while (c.next()) {
                WalEntry e = c.entry();
                if (e.record() instanceof WalRecord.TxnBoundary tb) {
                    boundaries++;
                    lastXid = tb.xid();
                    lastStatus = tb.status();
                }
            }
            assertEquals(2, boundaries);
            assertEquals(aborted.id(), lastXid);
            assertEquals(TxnStatus.ABORTED, lastStatus);
        }
    }

    private MvccTxnManager newTm(FileWal wal) {
        InMemoryClog clog = new InMemoryClog();
        return new MvccTxnManager(wal, clog, clog, new InMemorySharedBuffer(1024));
    }

    @SuppressWarnings("unused")
    private static int countMutations(MutationCursor c) {
        int n = 0;
        while (c.next()) n++;
        return n;
    }
}

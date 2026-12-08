package com.example.dbapp.storage.buffer.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.MutationCursor;
import com.example.dbapp.txn.ClogReader;
import com.example.dbapp.txn.TxnStatus;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemorySharedBufferTest {

    private final TableId users = new TableId("users");

    @Test
    void bytesLimitReturnsConstructorValue() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        assertEquals(1024L, buf.bytesLimit());
    }

    @Test
    void emptyBufferHasZeroBytes() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        assertEquals(0L, buf.bytesUsed());
    }

    @Test
    void appendGrowsBytesUsed() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        buf.append(autoCommit(1, "a"));
        assertTrue(buf.bytesUsed() > 0);
    }

    @Test
    void drainReturnsAutoCommitMutations() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        buf.append(autoCommit(1, "a"));
        buf.append(autoCommit(2, "b"));

        List<Mutation> drained = drainAll(buf, new FakeClog());
        assertEquals(2, drained.size());
        assertEquals(0L, buf.bytesUsed(), "buffer пуст после drain");
    }

    @Test
    void drainReturnsCommittedMutations() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        TxnId x = new TxnId(1);
        buf.append(withXid(x, 1, "a"));

        FakeClog clog = new FakeClog();
        clog.mark(x, TxnStatus.COMMITTED);

        List<Mutation> drained = drainAll(buf, clog);
        assertEquals(1, drained.size());
        assertEquals(x, drained.get(0).xid());
    }

    @Test
    void drainLeavesPendingInBuffer() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        TxnId x = new TxnId(1);
        buf.append(withXid(x, 1, "a"));
        long bytesBefore = buf.bytesUsed();

        List<Mutation> drained = drainAll(buf, new FakeClog());
        assertTrue(drained.isEmpty(), "pending не выдаётся");
        assertEquals(bytesBefore, buf.bytesUsed(), "pending остаётся в buffer, bytesUsed не меняется");
    }

    @Test
    void drainRemovesAbortedWithoutYielding() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        TxnId x = new TxnId(1);
        buf.append(withXid(x, 1, "a"));

        FakeClog clog = new FakeClog();
        clog.mark(x, TxnStatus.ABORTED);

        List<Mutation> drained = drainAll(buf, clog);
        assertTrue(drained.isEmpty(), "aborted не выдаётся");
        assertEquals(0L, buf.bytesUsed(), "aborted убран из buffer");
    }

    @Test
    void drainMixesStatusesCorrectly() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        TxnId c = new TxnId(1), p = new TxnId(2), a = new TxnId(3);
        buf.append(withXid(c, 1, "committed"));
        buf.append(withXid(p, 2, "pending"));
        buf.append(withXid(a, 3, "aborted"));
        long bytesPendingOnly = buf.bytesUsed();

        FakeClog clog = new FakeClog();
        clog.mark(c, TxnStatus.COMMITTED);
        clog.mark(a, TxnStatus.ABORTED);

        List<Mutation> drained = drainAll(buf, clog);
        assertEquals(1, drained.size());
        assertEquals(c, drained.get(0).xid());
        assertTrue(buf.bytesUsed() > 0, "pending остался в buffer");
        assertTrue(buf.bytesUsed() < bytesPendingOnly, "aborted и committed убраны");
    }

    @Test
    void discardRemovesMutationsOfXid() {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024);
        TxnId x = new TxnId(1);
        buf.append(withXid(x, 1, "a"));
        buf.append(withXid(x, 2, "b"));
        buf.append(autoCommit(3, "c"));

        buf.discard(x);

        List<Mutation> drained = drainAll(buf, new FakeClog());
        assertEquals(1, drained.size(), "осталась только auto-commit запись");
        assertEquals(3, drained.get(0).key().value());
    }

    @Test
    void concurrentAppendsAllVisibleOnDrain() throws InterruptedException {
        InMemorySharedBuffer buf = new InMemorySharedBuffer(1024L * 1024);
        int n = 200;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch latch = new CountDownLatch(n);
        try {
            for (int i = 1; i <= n; i++) {
                int id = i;
                pool.submit(() -> {
                    buf.append(autoCommit(id, "x-" + id));
                    latch.countDown();
                });
            }
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdown();
        }
        List<Mutation> drained = drainAll(buf, new FakeClog());
        assertEquals(n, drained.size());
    }

    private Mutation autoCommit(int id, String name) {
        return Mutation.autoCommit(Op.INSERT, users, new RowKey(id),
                new Row(new RowKey(id), new Object[]{id, name}));
    }

    private Mutation withXid(TxnId xid, int id, String name) {
        return new Mutation(Op.INSERT, users, new RowKey(id),
                new Row(new RowKey(id), new Object[]{id, name}), xid);
    }

    private List<Mutation> drainAll(InMemorySharedBuffer buf, ClogReader clog) {
        List<Mutation> result = new ArrayList<>();
        try (MutationCursor c = buf.drain(clog)) {
            while (c.next()) result.add(c.mutation());
        }
        return result;
    }

    private static final class FakeClog implements ClogReader {
        private final Map<TxnId, TxnStatus> statuses = new HashMap<>();
        void mark(TxnId xid, TxnStatus status) { statuses.put(xid, status); }
        @Override public TxnStatus status(TxnId xid) { return statuses.get(xid); }
    }
}

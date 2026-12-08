package com.example.dbapp.storage.buffer.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.MutationCursor;
import com.example.dbapp.storage.buffer.SharedBuffer;
import com.example.dbapp.txn.ClogReader;
import com.example.dbapp.txn.TxnStatus;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public final class InMemorySharedBuffer implements SharedBuffer {

    private final long bytesLimit;
    private final List<Entry> entries = new ArrayList<>();
    private long bytesUsed;

    public InMemorySharedBuffer(long bytesLimit) {
        this.bytesLimit = bytesLimit;
    }

    @Override
    public long bytesLimit() {
        return bytesLimit;
    }

    @Override
    public synchronized long bytesUsed() {
        return bytesUsed;
    }

    @Override
    public synchronized void append(Mutation mutation) {
        long size = estimateSize(mutation);
        entries.add(new Entry(mutation, size));
        bytesUsed += size;
    }

    @Override
    public synchronized MutationCursor drain(ClogReader clog) {
        List<Mutation> drained = new ArrayList<>();
        Iterator<Entry> it = entries.iterator();
        while (it.hasNext()) {
            Entry e = it.next();
            TxnStatus status = statusOf(e.mutation, clog);
            if (status == TxnStatus.COMMITTED) {
                drained.add(e.mutation);
                bytesUsed -= e.size;
                it.remove();
            } else if (status == TxnStatus.ABORTED) {
                bytesUsed -= e.size;
                it.remove();
            }
            // PENDING / null — оставляем
        }
        return new ListMutationCursor(drained.iterator());
    }

    @Override
    public synchronized void discard(TxnId xid) {
        Iterator<Entry> it = entries.iterator();
        while (it.hasNext()) {
            Entry e = it.next();
            if (xid.equals(e.mutation.xid())) {
                bytesUsed -= e.size;
                it.remove();
            }
        }
    }

    private static TxnStatus statusOf(Mutation m, ClogReader clog) {
        if (m.xid() == null) return TxnStatus.COMMITTED;
        return clog.status(m.xid());
    }

    private static long estimateSize(Mutation m) {
        long sz = 4; // op tag
        sz += estimateValue(m.key().value());
        if (m.row() != null) {
            sz += estimateValue(m.row().key().value());
            for (Object v : m.row().values()) sz += estimateValue(v);
        }
        return sz;
    }

    private static long estimateValue(Object v) {
        if (v == null) return 0;
        if (v instanceof Integer) return 4;
        if (v instanceof Long) return 8;
        if (v instanceof String s) return 2L * s.length();
        return 8;
    }

    private record Entry(Mutation mutation, long size) {}

    private static final class ListMutationCursor implements MutationCursor {
        private final Iterator<Mutation> it;
        private Mutation current;
        private boolean closed;

        ListMutationCursor(Iterator<Mutation> it) { this.it = it; }

        @Override public boolean next() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (it.hasNext()) { current = it.next(); return true; }
            current = null; return false;
        }
        @Override public Mutation mutation() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (current == null) throw new IllegalStateException("call next() first");
            return current;
        }
        @Override public void close() { closed = true; }
    }
}

package com.example.dbapp.txn.impl;

import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.buffer.BufferAbort;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.WalWriter;
import com.example.dbapp.txn.ClogReader;
import com.example.dbapp.txn.ClogWriter;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.Snapshot;
import com.example.dbapp.txn.TransactionManager;
import com.example.dbapp.txn.TxnContext;
import com.example.dbapp.txn.TxnStatus;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

public final class MvccTxnManager implements TransactionManager {

    private final WalWriter wal;
    private final ClogWriter clogWriter;
    private final ClogReader clogReader;
    private final BufferAbort bufferAbort;
    private final AtomicLong xidCounter = new AtomicLong(0);

    public MvccTxnManager(WalWriter wal, ClogWriter clogWriter, ClogReader clogReader, BufferAbort bufferAbort) {
        this.wal = wal;
        this.clogWriter = clogWriter;
        this.clogReader = clogReader;
        this.bufferAbort = bufferAbort;
    }

    @Override
    public TxnContext begin(IsolationLevel level) {
        TxnId xid = new TxnId(xidCounter.incrementAndGet());
        return new TxnContext(xid, level);
    }

    @Override
    public void commit(TxnContext txn) {
        wal.append(new WalRecord.TxnBoundary(txn.id(), TxnStatus.COMMITTED));
        wal.fsync();
        clogWriter.mark(txn.id(), TxnStatus.COMMITTED);
    }

    @Override
    public void abort(TxnContext txn) {
        wal.append(new WalRecord.TxnBoundary(txn.id(), TxnStatus.ABORTED));
        wal.fsync();
        clogWriter.mark(txn.id(), TxnStatus.ABORTED);
        bufferAbort.discard(txn.id());
    }

    @Override
    public Snapshot snapshot(TxnContext txn) {
        return new FixedSnapshot(clogReader.committedXids());
    }

    private static final class FixedSnapshot implements Snapshot {
        private final Set<TxnId> committed;

        FixedSnapshot(Set<TxnId> committed) {
            this.committed = Set.copyOf(committed);
        }

        @Override
        public boolean isVisible(TxnId xid) {
            if (xid == null) return true; // auto-commit
            return committed.contains(xid);
        }
    }
}

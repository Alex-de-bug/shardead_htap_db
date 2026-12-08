package com.example.dbapp.storage.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.Catalog;
import com.example.dbapp.storage.MutationCursor;
import com.example.dbapp.storage.buffer.SharedBuffer;
import com.example.dbapp.storage.rowstore.RowStore;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalReader;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.txn.Clog;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class RecoveryService {

    private final WalReader wal;
    private final Clog clog;
    private final SharedBuffer buffer;
    private final RowStore rowStore;
    private final Catalog durableCatalog;

    public RecoveryService(WalReader wal, Clog clog, SharedBuffer buffer,
                           RowStore rowStore, Catalog durableCatalog) {
        this.wal = wal;
        this.clog = clog;
        this.buffer = buffer;
        this.rowStore = rowStore;
        this.durableCatalog = durableCatalog;
    }

    public void recover() {
        restoreCatalog();
        List<Mutation> replayed = replayWal();
        for (Mutation m : replayed) buffer.append(m);
        try (MutationCursor c = buffer.drain(clog)) {
            while (c.next()) apply(c.mutation());
        }
    }

    // DDL не журналируется в WAL: схемы восстанавливаем из персистентного
    // каталога column store, rowstore — in-memory и стартует пустым.
    private void restoreCatalog() {
        Set<TableId> existing = new HashSet<>();
        rowStore.tables().forEach(existing::add);
        for (TableId table : durableCatalog.tables()) {
            if (!existing.contains(table)) {
                rowStore.createTable(table, durableCatalog.schema(table));
            }
        }
    }

    private List<Mutation> replayWal() {
        List<Mutation> replayed = new ArrayList<>();
        try (WalEntryCursor c = wal.replay()) {
            while (c.next()) {
                WalRecord record = c.entry().record();
                if (record instanceof WalRecord.DataChange d) {
                    replayed.add(d.mutation());
                } else if (record instanceof WalRecord.TxnBoundary b) {
                    clog.mark(b.xid(), b.status());
                } else if (record instanceof WalRecord.SpillMark sm) {
                    replayed.removeIf(m -> m.table().equals(sm.table()));
                }
            }
        }
        return replayed;
    }

    // No-Force: Mutation UPDATE/DELETE несут полную новую версию строки, поэтому
    // после рестарта UPDATE применяется как upsert, DELETE — идемпотентно.
    private void apply(Mutation m) {
        rowStore.apply(m);
    }
}

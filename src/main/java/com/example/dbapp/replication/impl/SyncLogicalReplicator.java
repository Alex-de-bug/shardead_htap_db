package com.example.dbapp.replication.impl;

import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.ShardKey;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.replication.LogicalChange;
import com.example.dbapp.replication.ReplicationTransport;
import com.example.dbapp.replication.Replicator;
import com.example.dbapp.storage.Catalog;
import com.example.dbapp.storage.MutableTableStore;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalReader;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.txn.ClogWriter;
import com.example.dbapp.txn.TxnStatus;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public final class SyncLogicalReplicator implements Replicator {

    private final WalReader wal;
    private final ShardRouter router;
    private final ReplicationTransport transport;
    private final MutableTableStore localStorage;
    private final ClogWriter localClog;
    private final AtomicLong appliedLsn;
    private final Catalog catalog;

    public SyncLogicalReplicator(WalReader wal, ShardRouter router, ReplicationTransport transport,
                                 MutableTableStore localStorage, ClogWriter localClog,
                                 AtomicLong appliedLsn, Catalog catalog) {
        if (wal == null || router == null || transport == null || localStorage == null
                || localClog == null || appliedLsn == null || catalog == null) {
            throw new IllegalArgumentException("all replicator dependencies are required");
        }
        this.wal = wal;
        this.router = router;
        this.transport = transport;
        this.localStorage = localStorage;
        this.localClog = localClog;
        this.appliedLsn = appliedLsn;
        this.catalog = catalog;
    }

    // sync + all-slaves: transport.send возвращается только после ack получателя
    @Override
    public void replicate(LogicalChange change) {
        sendChange(change, null);
    }

    @Override
    public void catchUp(NodeRef target, long fromLsn) {
        if (target == null) throw new IllegalArgumentException("target is required");
        long start = fromLsn == Long.MAX_VALUE ? Long.MAX_VALUE : fromLsn + 1;
        Map<TxnId, Pending> pending = new LinkedHashMap<>();
        try (WalEntryCursor cursor = wal.replayFrom(start)) {
            while (cursor.next()) {
                long lsn = cursor.entry().lsn();
                WalRecord record = cursor.entry().record();
                if (record instanceof WalRecord.DataChange data) {
                    Mutation mutation = data.mutation();
                    if (mutation.xid() == null) {
                        sendChange(new LogicalChange(lsn, null, List.of(mutation)), target);
                    } else {
                        pending.computeIfAbsent(mutation.xid(), x -> new Pending()).mutations.add(mutation);
                    }
                } else if (record instanceof WalRecord.TxnBoundary boundary) {
                    Pending committed = pending.remove(boundary.xid());
                    if (committed != null && boundary.status() == TxnStatus.COMMITTED) {
                        sendChange(new LogicalChange(lsn, boundary.xid(), committed.mutations), target);
                    }
                }
            }
        }
    }

    @Override
    public void apply(LogicalChange change) {
        for (Mutation mutation : change.mutations()) {
            applyMutation(mutation);
        }
        if (change.xid() != null) {
            localClog.mark(change.xid(), TxnStatus.COMMITTED);
        }
        appliedLsn.updateAndGet(current -> Math.max(current, change.lsn()));
    }

    @Override
    public long appliedLsn() {
        return appliedLsn.get();
    }

    private void sendChange(LogicalChange change, NodeRef target) {
        if (change.mutations().isEmpty()) return;
        Map<ShardId, List<Mutation>> byShard = new LinkedHashMap<>();
        for (Mutation mutation : change.mutations()) {
            byShard.computeIfAbsent(shardOf(mutation), shard -> new ArrayList<>()).add(mutation);
        }
        for (Map.Entry<ShardId, List<Mutation>> entry : byShard.entrySet()) {
            LogicalChange shardChange = new LogicalChange(
                    change.lsn(), change.xid(), entry.getValue());
            if (target == null) {
                for (NodeRef replica : router.replicasOf(entry.getKey())) {
                    transport.send(replica, shardChange);
                }
            } else if (router.replicasOf(entry.getKey()).contains(target)) {
                transport.send(target, shardChange);
            }
        }
    }

    private ShardId shardOf(Mutation mutation) {
        Schema schema = catalog.schema(mutation.table());
        Object shardValue;
        if (mutation.row() != null) {
            shardValue = mutation.row().values()[schema.shardKeyIndex()];
        } else if (schema.shardKeyIndex() == schema.pkIndex()) {
            // DELETE несёт только RowKey; для MVP shardKey == pk
            shardValue = mutation.key().value();
        } else {
            throw new UnsupportedOperationException(
                    "DELETE replication requires shardKeyIndex == pkIndex");
        }
        if (shardValue == null) {
            throw new IllegalArgumentException("shard key must not be null");
        }
        return router.locate(new ShardKey(shardValue));
    }

    private void applyMutation(Mutation mutation) {
        localStorage.apply(mutation);
    }

    private static final class Pending {
        final List<Mutation> mutations = new ArrayList<>();
    }
}

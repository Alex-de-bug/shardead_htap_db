package com.example.dbapp.replication.impl;

import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.cluster.impl.ShardInfo;
import com.example.dbapp.cluster.impl.StaticShardRouter;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.replication.LogicalChange;
import com.example.dbapp.replication.ReplicationTransport;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.impl.HybridStorageImpl;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.spill.impl.SpillWorkerImpl;
import com.example.dbapp.storage.spill.impl.WatermarkSpillPolicy;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.TxnContext;
import com.example.dbapp.txn.TxnStatus;
import com.example.dbapp.txn.impl.InMemoryClog;
import com.example.dbapp.txn.impl.MvccTxnManager;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncLogicalReplicatorTest {

    @TempDir
    Path tempDir;

    private final NodeRef a = new NodeRef("a");
    private final NodeRef b = new NodeRef("b");
    private final NodeRef c = new NodeRef("c");
    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0);

    @Test
    void replicateSendsToAllReplicasAndWaitsForEach() {
        InMemoryRowStore leader = store("leader");
        List<NodeRef> targets = new ArrayList<>();
        List<LogicalChange> changes = new ArrayList<>();
        SyncLogicalReplicator replicator = replicator(leader, leader, router(
                Map.of(new ShardId(0), new ShardInfo(a, List.of(b, c))), a),
                (target, change) -> { targets.add(target); changes.add(change); });

        TxnId xid = new TxnId(1);
        replicator.replicate(change(10, xid, mutation(1, Op.INSERT, xid)));

        assertEquals(List.of(b, c), targets);
        assertEquals(1, changes.get(0).mutations().size());
    }

    @Test
    void replicateSplitsMutationsByShardReplicas() {
        InMemoryRowStore leader = store("leader-split");
        List<NodeRef> targets = new ArrayList<>();
        List<Integer> keys = new ArrayList<>();
        ReplicationTransport transport = (target, change) -> {
            targets.add(target);
            for (Mutation m : change.mutations()) keys.add((Integer) m.key().value());
        };
        SyncLogicalReplicator replicator = replicator(leader, leader, router(Map.of(
                new ShardId(0), new ShardInfo(a, List.of(b)),
                new ShardId(1), new ShardInfo(b, List.of(c))), a), transport);

        TxnId xid = new TxnId(2);
        replicator.replicate(change(11, xid,
                mutation(0, Op.INSERT, xid), mutation(1, Op.INSERT, xid)));

        assertEquals(List.of(b, c), targets);
        assertEquals(List.of(0, 1), keys);
    }

    @Test
    void applyUpsertsIdempotentlyAndAdvancesAppliedLsn() {
        InMemoryRowStore slave = store("slave");
        InMemoryClog slaveClog = new InMemoryClog();
        AtomicLong appliedLsn = new AtomicLong();
        SyncLogicalReplicator replicator = new SyncLogicalReplicator(
                new FileWal(tempDir.resolve("slave-apply-wal.log")),
                StaticShardRouter.singleNode(b), (t, ch) -> { },
                slave, slaveClog, appliedLsn, slave);

        TxnId xid = new TxnId(5);
        LogicalChange change = change(5, xid, mutation(7, Op.INSERT, xid));
        replicator.apply(change);
        replicator.apply(change);

        assertEquals("v7", slave.get(users, new RowKey(7)).orElseThrow().values()[1]);
        assertEquals(1L, slave.estimateRowCount(users));
        assertEquals(5L, appliedLsn.get());
        assertEquals(TxnStatus.COMMITTED, slaveClog.status(xid));

        replicator.apply(change(3, new TxnId(6), mutation(8, Op.INSERT, new TxnId(6))));
        assertEquals(5L, appliedLsn.get(), "appliedLsn не откатывается назад");
    }

    @Test
    void catchUpSendsCommittedChangesAfterAppliedLsn() {
        Leader leader = Leader.open(tempDir.resolve("leader"), users, usersSchema);
        InMemoryRowStore slave = store("slave-catchup");
        InMemoryClog slaveClog = new InMemoryClog();
        AtomicLong slaveLsn = new AtomicLong();
        SyncLogicalReplicator slaveReplicator = new SyncLogicalReplicator(
                new FileWal(tempDir.resolve("slave-catchup-wal.log")),
                StaticShardRouter.singleNode(b), (t, ch) -> { },
                slave, slaveClog, slaveLsn, slave);
        SyncLogicalReplicator leaderReplicator = new SyncLogicalReplicator(
                leader.wal, router(Map.of(new ShardId(0), new ShardInfo(a, List.of(b))), a),
                (target, change) -> slaveReplicator.apply(change),
                leader.storage, leader.clog, new AtomicLong(), leader.storage);

        leader.insert(0, "a");
        leader.insert(1, "b");
        leaderReplicator.catchUp(b, 0L);

        assertEquals(2L, slave.estimateRowCount(users));
        assertTrue(slaveLsn.get() > 0);

        long checkpoint = slaveLsn.get();
        leader.insert(2, "c");
        leaderReplicator.catchUp(b, checkpoint);
        assertEquals(3L, slave.estimateRowCount(users));
        assertEquals("c", slave.get(users, new RowKey(2)).orElseThrow().values()[1]);
        leader.close();
    }

    @Test
    void abortedChangesAreNotSentByCatchUp() {
        Leader leader = Leader.open(tempDir.resolve("aborted"), users, usersSchema);
        InMemoryRowStore slave = store("slave-aborted");
        SyncLogicalReplicator slaveReplicator = new SyncLogicalReplicator(
                new FileWal(tempDir.resolve("slave-aborted-wal.log")),
                StaticShardRouter.singleNode(b), (t, ch) -> { },
                slave, new InMemoryClog(), new AtomicLong(), slave);
        SyncLogicalReplicator leaderReplicator = new SyncLogicalReplicator(
                leader.wal, router(Map.of(new ShardId(0), new ShardInfo(a, List.of(b))), a),
                (target, change) -> slaveReplicator.apply(change),
                leader.storage, leader.clog, new AtomicLong(), leader.storage);

        leader.insert(1, "committed");
        leader.abortedInsert(99, "aborted");
        leaderReplicator.catchUp(b, 0L);

        assertTrue(slave.get(users, new RowKey(1)).isPresent());
        assertTrue(slave.get(users, new RowKey(99)).isEmpty());
        leader.close();
    }

    @Test
    void catchUpDoesNothingForNonReplicaTarget() {
        Leader leader = Leader.open(tempDir.resolve("non-replica"), users, usersSchema);
        List<NodeRef> targets = new ArrayList<>();
        SyncLogicalReplicator replicator = new SyncLogicalReplicator(
                leader.wal, router(Map.of(new ShardId(0), new ShardInfo(a, List.of(b))), a),
                (target, change) -> targets.add(target),
                leader.storage, leader.clog, new AtomicLong(), leader.storage);
        leader.insert(1, "x");

        replicator.catchUp(c, 0L);
        assertTrue(targets.isEmpty());
        leader.close();
    }

    @Test
    void replicateRejectsDeleteWhenShardKeyDiffersFromPk() {
        TableId other = new TableId("other");
        Schema schema = new Schema(
                List.of(new Column("id", ColumnType.INT), new Column("shard", ColumnType.INT)), 0, 1);
        InMemoryRowStore leader = new InMemoryRowStore(1024L * 1024);
        leader.createTable(other, schema);
        SyncLogicalReplicator replicator = replicator(leader, leader,
                router(Map.of(new ShardId(0), new ShardInfo(a, List.of(b))), a),
                (target, change) -> { });
        TxnId xid = new TxnId(1);
        Mutation delete = new Mutation(Op.DELETE, other, new RowKey(1), null, xid);
        assertThrows(UnsupportedOperationException.class,
                () -> replicator.replicate(new LogicalChange(1, xid, List.of(delete))));
    }

    @Test
    void autoCommitChangeStaysAutoCommitOnApply() {
        InMemoryRowStore slave = store("slave-auto");
        InMemoryClog slaveClog = new InMemoryClog();
        SyncLogicalReplicator replicator = new SyncLogicalReplicator(
                new FileWal(tempDir.resolve("slave-auto-wal.log")),
                StaticShardRouter.singleNode(b), (t, ch) -> { },
                slave, slaveClog, new AtomicLong(), slave);

        LogicalChange change = new LogicalChange(1, null,
                List.of(new Mutation(Op.INSERT, users, new RowKey(1), row(1, "auto"), null)));
        replicator.apply(change);

        assertEquals("auto", slave.get(users, new RowKey(1)).orElseThrow().values()[1]);
    }

    private InMemoryRowStore store(String name) {
        InMemoryRowStore store = new InMemoryRowStore(1024L * 1024);
        store.createTable(users, usersSchema);
        return store;
    }

    private SyncLogicalReplicator replicator(com.example.dbapp.storage.MutableTableStore leader,
                                             com.example.dbapp.storage.Catalog catalog,
                                             ShardRouter router, ReplicationTransport transport) {
        return new SyncLogicalReplicator(
                new FileWal(tempDir.resolve("leader-" + System.nanoTime() + ".log")),
                router, transport, leader, new InMemoryClog(), new AtomicLong(), catalog);
    }

    private ShardRouter router(Map<ShardId, ShardInfo> topology, NodeRef self) {
        return new StaticShardRouter(topology, self);
    }

    private LogicalChange change(long lsn, TxnId xid, Mutation... mutations) {
        return new LogicalChange(lsn, xid, List.of(mutations));
    }

    private Mutation mutation(int id, Op op, TxnId xid) {
        return new Mutation(op, users, new RowKey(id), row(id, "v" + id), xid);
    }

    private Row row(int id, String name) {
        return new Row(new RowKey(id), new Object[]{id, name});
    }

    private static final class Leader implements AutoCloseable {
        final HybridStorage storage;
        final FileWal wal;
        final InMemoryClog clog;
        final MvccTxnManager tm;
        final TableId table;

        Leader(HybridStorage storage, FileWal wal, InMemoryClog clog, MvccTxnManager tm, TableId table) {
            this.storage = storage;
            this.wal = wal;
            this.clog = clog;
            this.tm = tm;
            this.table = table;
        }

        static Leader open(Path dir, TableId table, Schema schema) {
            InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            FileWal wal = new FileWal(dir.resolve("wal.log"));
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            HybridStorage storage = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog,
                    new WatermarkSpillPolicy(1.0), new SpillWorkerImpl(rs, cs, wal, rs));
            storage.createTable(table, schema);
            return new Leader(storage, wal, clog, tm, table);
        }

        void insert(int id, String name) {
            storage.insert(table, row(id, name));
        }

        void abortedInsert(int id, String name) {
            TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);
            try {
                wal.append(new com.example.dbapp.storage.wal.WalRecord.DataChange(
                        new Mutation(Op.INSERT, table, new RowKey(id), row(id, name), ctx.id())));
                wal.fsync();
            } finally {
                tm.abort(ctx);
            }
        }

        private static Row row(int id, String name) {
            return new Row(new RowKey(id), new Object[]{id, name});
        }

        @Override public void close() { wal.close(); }
    }
}

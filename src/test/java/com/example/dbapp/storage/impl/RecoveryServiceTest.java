package com.example.dbapp.storage.impl;

import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.spill.impl.SpillWorkerImpl;
import com.example.dbapp.storage.spill.impl.WatermarkSpillPolicy;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.TxnContext;
import com.example.dbapp.txn.impl.InMemoryClog;
import com.example.dbapp.txn.impl.MvccTxnManager;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryServiceTest {

    @TempDir
    Path tempDir;

    private final TableId users = new TableId("users");
    private final Schema usersSchema = new Schema(
            List.of(new Column("id", ColumnType.INT), new Column("name", ColumnType.STRING)),
            0, 0);

    @Test
    void recoversCommittedRowsAfterRestartWithoutSpill() {
        Path dir = tempDir.resolve("no-spill");
        try (FileWal wal = new FileWal(dir.resolve("wal.log"))) {
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            HybridStorage hs = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog,
                    new WatermarkSpillPolicy(1.0), new SpillWorkerImpl(rs, cs, wal, rs));

            hs.createTable(users, usersSchema);
            hs.insert(users, row(1, "alice"));
            hs.insert(users, row(2, "bob"));
            assertEquals(2L, rs.estimateRowCount(users));
        }

        Recovered recovered = recover(dir);
        try {
            assertEquals("alice", recovered.rs.get(users, new RowKey(1)).orElseThrow().values()[1]);
            assertEquals("bob", recovered.rs.get(users, new RowKey(2)).orElseThrow().values()[1]);
            assertEquals(2L, recovered.rs.estimateRowCount(users));
        } finally {
            recovered.close();
        }
    }

    @Test
    void spillMarkSkipsAlreadySpilledRowsOnRecovery() {
        Path dir = tempDir.resolve("spill");
        try (FileWal wal = new FileWal(dir.resolve("wal.log"))) {
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            InMemoryRowStore rs = new InMemoryRowStore(16L);
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);
            HybridStorage hs = new HybridStorageImpl(rs, cs, buffer, wal, tm, clog,
                    new WatermarkSpillPolicy(0.5), new SpillWorkerImpl(rs, cs, wal, rs));

            hs.createTable(users, usersSchema);
            hs.insert(users, row(1, "alice"));
            hs.insert(users, row(2, "bob"));
            assertEquals(0L, rs.estimateRowCount(users), "rowstore пуст после spill");
            assertEquals(2L, cs.estimateRowCount(users));
        }

        Recovered recovered = recover(dir);
        try {
            assertEquals(0L, recovered.rs.estimateRowCount(users),
                    "DataChange до SpillMark не должен повторно лечь в rowstore");
            assertEquals(2L, recovered.cs.estimateRowCount(users));
            assertEquals("alice", recovered.cs.get(users, new RowKey(1)).orElseThrow().values()[1]);
            assertEquals("bob", recovered.cs.get(users, new RowKey(2)).orElseThrow().values()[1]);
        } finally {
            recovered.close();
        }
    }

    @Test
    void recoversCommittedChangeThatWasNotDrainedBeforeCrash() {
        Path dir = tempDir.resolve("commit-before-drain");
        try (FileWal wal = new FileWal(dir.resolve("wal.log"))) {
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            cs.createTable(users, usersSchema);
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);

            TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);
            Mutation m = new Mutation(Op.INSERT, users, new RowKey(7), row(7, "crash"), ctx.id());
            wal.append(new WalRecord.DataChange(m));
            wal.fsync();
            tm.commit(ctx);
        }

        Recovered recovered = recover(dir);
        try {
            assertEquals("crash", recovered.rs.get(users, new RowKey(7)).orElseThrow().values()[1]);
        } finally {
            recovered.close();
        }
    }

    @Test
    void abortedChangeIsNotAppliedOnRecovery() {
        Path dir = tempDir.resolve("aborted");
        try (FileWal wal = new FileWal(dir.resolve("wal.log"))) {
            DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
            cs.createTable(users, usersSchema);
            InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
            InMemoryClog clog = new InMemoryClog();
            MvccTxnManager tm = new MvccTxnManager(wal, clog, clog, buffer);

            TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);
            Mutation m = new Mutation(Op.INSERT, users, new RowKey(9), row(9, "aborted"), ctx.id());
            wal.append(new WalRecord.DataChange(m));
            wal.fsync();
            tm.abort(ctx);
        }

        Recovered recovered = recover(dir);
        try {
            assertTrue(recovered.rs.get(users, new RowKey(9)).isEmpty());
        } finally {
            recovered.close();
        }
    }

    private Recovered recover(Path dir) {
        FileWal wal = new FileWal(dir.resolve("wal.log"));
        DiskColumnStore cs = new DiskColumnStore(dir.resolve("col"));
        InMemoryRowStore rs = new InMemoryRowStore(1024L * 1024);
        InMemoryClog clog = new InMemoryClog();
        InMemorySharedBuffer buffer = new InMemorySharedBuffer(1024L * 1024);
        try {
            new RecoveryService(wal, clog, buffer, rs, cs).recover();
        } catch (RuntimeException e) {
            wal.close();
            throw e;
        }
        return new Recovered(wal, cs, rs);
    }

    private Row row(int id, String name) {
        return new Row(new RowKey(id), new Object[]{id, name});
    }

    private static final class Recovered implements AutoCloseable {
        final FileWal wal;
        final DiskColumnStore cs;
        final InMemoryRowStore rs;

        Recovered(FileWal wal, DiskColumnStore cs, InMemoryRowStore rs) {
            this.wal = wal;
            this.cs = cs;
            this.rs = rs;
        }

        @Override public void close() { wal.close(); }
    }
}

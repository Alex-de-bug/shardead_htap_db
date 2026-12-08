package com.example.dbapp;

import com.example.dbapp.cluster.Gateway;
import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.cluster.impl.LocalGateway;
import com.example.dbapp.cluster.impl.StaticShardRouter;
import com.example.dbapp.query.QueryEngine;
import com.example.dbapp.query.impl.LocalQueryEngine;
import com.example.dbapp.query.impl.VolcanoPlanner;
import com.example.dbapp.rest.RestServer;
import com.example.dbapp.rest.impl.HttpRestServer;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.buffer.impl.InMemorySharedBuffer;
import com.example.dbapp.storage.colstore.impl.DiskColumnStore;
import com.example.dbapp.storage.impl.HybridStorageImpl;
import com.example.dbapp.storage.impl.RecoveryService;
import com.example.dbapp.storage.rowstore.impl.InMemoryRowStore;
import com.example.dbapp.storage.spill.impl.SpillWorkerImpl;
import com.example.dbapp.storage.spill.impl.WatermarkSpillPolicy;
import com.example.dbapp.storage.wal.impl.FileWal;
import com.example.dbapp.txn.impl.InMemoryClog;
import com.example.dbapp.txn.impl.MvccTxnManager;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public final class Main {

    public static void main(String[] args) throws IOException {
        Path dataDir = Path.of(args.length > 0 ? args[0] : "data");
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 8080;
        Components components = open(dataDir, port);
        components.rest().start();
        Runtime.getRuntime().addShutdownHook(new Thread(components::close));
        System.out.println("HTAP DB listening on http://localhost:" + port + "/sql");
    }

    public static Components open(Path dataDir, int port) throws IOException {
        long rowstoreLimit = envLong("ROWSTORE_LIMIT_BYTES", 64L * 1024 * 1024);
        double spillThreshold = envDouble("SPILL_THRESHOLD", 0.8);
        return open(dataDir, port, rowstoreLimit, spillThreshold);
    }

    public static Components open(Path dataDir, int port, long rowstoreLimit, double spillThreshold)
            throws IOException {
        if (rowstoreLimit <= 0) {
            throw new IllegalArgumentException("ROWSTORE_LIMIT_BYTES must be > 0");
        }
        if (spillThreshold <= 0.0 || spillThreshold > 1.0) {
            throw new IllegalArgumentException("SPILL_THRESHOLD must be in (0, 1]");
        }
        Files.createDirectories(dataDir);
        NodeRef self = new NodeRef("node-1");

        FileWal wal = new FileWal(dataDir.resolve("wal.log"));
        InMemoryClog clog = new InMemoryClog();
        DiskColumnStore columnStore = new DiskColumnStore(dataDir.resolve("columns"));
        InMemoryRowStore rowStore = new InMemoryRowStore(rowstoreLimit);
        InMemorySharedBuffer buffer = new InMemorySharedBuffer(16L * 1024 * 1024);

        WatermarkSpillPolicy policy = new WatermarkSpillPolicy(spillThreshold);
        SpillWorkerImpl spillWorker = new SpillWorkerImpl(rowStore, columnStore, wal, rowStore);
        MvccTxnManager txnManager = new MvccTxnManager(wal, clog, clog, buffer);
        HybridStorage storage = new HybridStorageImpl(
                rowStore, columnStore, buffer, wal, txnManager, clog, policy, spillWorker);

        new RecoveryService(wal, clog, buffer, rowStore, columnStore).recover();

        QueryEngine engine = new LocalQueryEngine(new VolcanoPlanner(), storage);
        ShardRouter router = StaticShardRouter.singleNode(self);
        Gateway gateway = new LocalGateway(router, engine, self, (target, sql) -> {
            throw new UnsupportedOperationException("RPC is not configured for single-node mode");
        }, storage);
        RestServer rest = new HttpRestServer(gateway, port);
        return new Components(gateway, rest, wal);
    }

    private static long envLong(String name, long defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Long.parseLong(value);
    }

    private static double envDouble(String name, double defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Double.parseDouble(value);
    }

    public record Components(Gateway gateway, RestServer rest, FileWal wal) implements AutoCloseable {
        @Override public void close() {
            rest.close();
            wal.close();
        }
    }
}

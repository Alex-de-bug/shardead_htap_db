package com.example.dbapp.storage.impl;

import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.MutationCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import com.example.dbapp.storage.buffer.SharedBuffer;
import com.example.dbapp.storage.colstore.ColumnStore;
import com.example.dbapp.storage.rowstore.RowStore;
import com.example.dbapp.storage.spill.SpillPolicy;
import com.example.dbapp.storage.spill.SpillWorker;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.WalWriter;
import com.example.dbapp.txn.Clog;
import com.example.dbapp.txn.IsolationLevel;
import com.example.dbapp.txn.Snapshot;
import com.example.dbapp.txn.TransactionManager;
import com.example.dbapp.txn.TxnContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

// shortcut: HybridStorage осознанно принимает толстые RowStore/ColumnStore (а не узкие)
// — это единственный компонент, который реально использует все их роли одновременно
public final class HybridStorageImpl implements HybridStorage {

    private final RowStore rowStore;
    private final ColumnStore columnStore;
    private final SharedBuffer buffer;
    private final WalWriter wal;
    private final TransactionManager tm;
    private final Clog clog;
    private final SpillPolicy spillPolicy;
    private final SpillWorker spillWorker;

    public HybridStorageImpl(RowStore rowStore,
                             ColumnStore columnStore,
                             SharedBuffer buffer,
                             WalWriter wal,
                             TransactionManager tm,
                             Clog clog,
                             SpillPolicy spillPolicy,
                             SpillWorker spillWorker) {
        this.rowStore = rowStore;
        this.columnStore = columnStore;
        this.buffer = buffer;
        this.wal = wal;
        this.tm = tm;
        this.clog = clog;
        this.spillPolicy = spillPolicy;
        this.spillWorker = spillWorker;
    }

    @Override
    public void createTable(TableId table, Schema schema) {
        rowStore.createTable(table, schema);
        columnStore.createTable(table, schema);
    }

    @Override
    public void dropTable(TableId table) {
        rowStore.dropTable(table);
        columnStore.dropTable(table);
    }

    @Override
    public Schema schema(TableId table) {
        return rowStore.schema(table);
    }

    @Override
    public Iterable<TableId> tables() {
        return rowStore.tables();
    }

    @Override
    public long estimateRowCount(TableId table) {
        return rowStore.estimateRowCount(table) + columnStore.estimateRowCount(table);
    }

    // shortcut: статсы двух слоёв сливаются приблизительно; duplicate values
    // между rowstore и colstore могут завысить distinctCount (контракт 08 допускает)
    @Override
    public ColumnStats columnStats(TableId table, String column) {
        ColumnStats fresh = rowStore.columnStats(table, column);
        ColumnStats cold = columnStore.columnStats(table, column);
        long freshRows = rowStore.estimateRowCount(table);
        long coldRows = columnStore.estimateRowCount(table);
        long total = freshRows + coldRows;
        if (total == 0) return new ColumnStats(null, null, 0L, 0.0);
        double nullFraction = (fresh.nullFraction() * freshRows + cold.nullFraction() * coldRows) / total;
        return new ColumnStats(
                minOf(fresh.min(), cold.min()),
                maxOf(fresh.max(), cold.max()),
                fresh.distinctCount() + cold.distinctCount(),
                nullFraction);
    }

    private static Object minOf(Object a, Object b) {
        if (a == null) return b;
        if (b == null) return a;
        return compareValues(a, b) <= 0 ? a : b;
    }

    private static Object maxOf(Object a, Object b) {
        if (a == null) return b;
        if (b == null) return a;
        return compareValues(a, b) >= 0 ? a : b;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareValues(Object a, Object b) {
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue());
        }
        return ((Comparable) a).compareTo(b);
    }

    @Override
    public Optional<Row> get(TableId table, RowKey key, Snapshot snapshot) {
        schema(table);
        Optional<Row> fromRow = rowStore.get(table, key, snapshot);
        if (fromRow.isPresent()) return fromRow;
        return columnStore.get(table, key, snapshot);
    }

    @Override
    public RowCursor scan(ScanSpecification spec) {
        Schema schema = rowStore.schema(spec.table());
        ScanSpecification raw = ScanSpecification.builder(spec.table())
                .filter(spec.filter())
                .snapshot(spec.snapshot())
                .build();
        return new ListCursor(RowPipeline.apply(schema, spec, mergedRows(raw)).iterator());
    }

    @Override
    public JoinedRowCursor join(JoinSpecification spec) {
        Schema leftSchema = rowStore.schema(spec.left());
        Schema rightSchema = rowStore.schema(spec.right());
        int leftJoinIndex = RowPipeline.columnIndex(leftSchema, spec.joinColumn());
        int rightJoinIndex = RowPipeline.columnIndex(rightSchema, spec.joinColumn());

        List<Row> leftRows = mergedRows(ScanSpecification.builder(spec.left())
                .filter(spec.filter())
                .snapshot(spec.snapshot())
                .build());
        RowPipeline.sortRows(leftSchema, spec.sort(), leftRows);

        Map<Object, List<Row>> rightByKey = new HashMap<>();
        for (Row r : mergedRows(ScanSpecification.builder(spec.right())
                .snapshot(spec.snapshot())
                .build())) {
            Object key = r.values()[rightJoinIndex];
            if (key != null) rightByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(r);
        }

        List<JoinedPair> pairs = new ArrayList<>();
        for (Row left : leftRows) {
            Object key = left.values()[leftJoinIndex];
            if (key == null) continue;
            for (Row right : rightByKey.getOrDefault(key, List.of())) {
                pairs.add(new JoinedPair(left, right));
            }
        }
        return new ListJoinedCursor(pairs);
    }

    private List<Row> mergedRows(ScanSpecification raw) {
        Map<RowKey, Row> cold = new LinkedHashMap<>();
        try (RowCursor c = columnStore.scan(raw)) {
            while (c.next()) cold.put(c.row().key(), c.row());
        }
        Map<RowKey, Row> merged = new LinkedHashMap<>();
        try (RowCursor c = rowStore.scan(raw)) {
            while (c.next()) merged.put(c.row().key(), c.row());
        }
        for (Map.Entry<RowKey, Row> e : cold.entrySet()) {
            merged.putIfAbsent(e.getKey(), e.getValue());
        }
        return new ArrayList<>(merged.values());
    }

    @Override
    public void insert(TableId table, Row row) {
        schema(table);
        if (rowStore.get(table, row.key(), null).isPresent()
                || columnStore.get(table, row.key(), null).isPresent()) {
            throw new IllegalStateException("duplicate key: " + row.key().value());
        }
        applyWithImplicitTxn(new Mutation(Op.INSERT, table, row.key(), row, null));
    }

    @Override
    public void update(TableId table, Row row) {
        schema(table);
        if (rowStore.get(table, row.key(), null).isPresent()) {
            applyWithImplicitTxn(new Mutation(Op.UPDATE, table, row.key(), row, null));
        } else if (columnStore.get(table, row.key(), null).isPresent()) {
            // load back: tombstone в cs + вставка актуальной версии в rs
            columnStore.tombstone(table, row.key());
            applyWithImplicitTxn(new Mutation(Op.INSERT, table, row.key(), row, null));
        } else {
            throw new IllegalStateException("key not found: " + row.key().value());
        }
    }

    @Override
    public void delete(TableId table, RowKey key) {
        schema(table);
        if (rowStore.get(table, key, null).isPresent()) {
            applyWithImplicitTxn(new Mutation(Op.DELETE, table, key, null, null));
        } else if (columnStore.get(table, key, null).isPresent()) {
            // shortcut: cold-delete только через tombstone в cs (persistent в tombstones.bin),
            // без WAL/buffer — ряда для удаления в rs всё равно нет
            columnStore.tombstone(table, key);
        } else {
            throw new IllegalStateException("key not found: " + key.value());
        }
    }

    private void applyWithImplicitTxn(Mutation templateWithoutXid) {
        TxnContext ctx = tm.begin(IsolationLevel.READ_COMMITTED);
        Mutation withXid = new Mutation(
                templateWithoutXid.op(),
                templateWithoutXid.table(),
                templateWithoutXid.key(),
                templateWithoutXid.row(),
                ctx.id());
        wal.append(new WalRecord.DataChange(withXid));
        wal.fsync();
        buffer.append(withXid);
        tm.commit(ctx);
        drainBufferToRowstore();
        if (spillPolicy.shouldSpill(rowStore)) {
            spillWorker.spillAll();
        }
    }

    private void drainBufferToRowstore() {
        try (MutationCursor c = buffer.drain(clog)) {
            while (c.next()) {
                applyToRowstore(c.mutation());
            }
        }
    }

    private void applyToRowstore(Mutation m) {
        rowStore.apply(m);
    }

    private record JoinedPair(Row left, Row right) {}

    private static final class ListJoinedCursor implements JoinedRowCursor {
        private final Iterator<JoinedPair> it;
        private JoinedPair current;
        private boolean closed;

        ListJoinedCursor(List<JoinedPair> pairs) { this.it = pairs.iterator(); }

        @Override public boolean next() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (it.hasNext()) { current = it.next(); return true; }
            current = null; return false;
        }
        @Override public Row left() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (current == null) throw new IllegalStateException("call next() first");
            return current.left();
        }
        @Override public Row right() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (current == null) throw new IllegalStateException("call next() first");
            return current.right();
        }
        @Override public void close() { closed = true; }
    }

    private static final class ListCursor implements RowCursor {
        private final Iterator<Row> it;
        private Row current;
        private boolean closed;

        ListCursor(Iterator<Row> it) { this.it = it; }

        @Override public boolean next() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (it.hasNext()) { current = it.next(); return true; }
            current = null; return false;
        }
        @Override public Row row() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (current == null) throw new IllegalStateException("call next() first");
            return current;
        }
        @Override public void close() { closed = true; }
    }
}

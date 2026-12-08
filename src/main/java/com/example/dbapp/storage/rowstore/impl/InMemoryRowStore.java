package com.example.dbapp.storage.rowstore.impl;

import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import com.example.dbapp.storage.impl.RowPipeline;
import com.example.dbapp.storage.rowstore.RowStore;
import com.example.dbapp.txn.Snapshot;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

public final class InMemoryRowStore implements RowStore {

    private final long bytesLimit;
    private final ConcurrentMap<TableId, Schema> schemas = new ConcurrentHashMap<>();
    private final ConcurrentMap<TableId, TableState> tables = new ConcurrentHashMap<>();
    private final AtomicLong bytesUsed = new AtomicLong(0);

    public InMemoryRowStore(long bytesLimit) {
        this.bytesLimit = bytesLimit;
    }

    @Override
    public long bytesLimit() {
        return bytesLimit;
    }

    @Override
    public long bytesUsed() {
        return bytesUsed.get();
    }

    @Override
    public void createTable(TableId table, Schema schema) {
        schemas.put(table, schema);
        tables.put(table, new TableState());
    }

    @Override
    public void dropTable(TableId table) {
        schemas.remove(table);
        TableState s = tables.remove(table);
        if (s != null) {
            bytesUsed.addAndGet(-s.totalBytes());
        }
    }

    @Override
    public Schema schema(TableId table) {
        Schema s = schemas.get(table);
        if (s == null) throw new IllegalArgumentException("unknown table: " + table.name());
        return s;
    }

    @Override
    public Iterable<TableId> tables() {
        return schemas.keySet();
    }

    @Override
    public long estimateRowCount(TableId table) {
        schema(table);
        return visibleRows(table, null).size();
    }

    @Override
    public ColumnStats columnStats(TableId table, String column) {
        Schema schema = schema(table);
        int idx = RowPipeline.columnIndex(schema, column);
        List<Row> rows = visibleRows(table, null);
        if (rows.isEmpty()) return new ColumnStats(null, null, 0L, 0.0);
        Object min = null;
        Object max = null;
        long nulls = 0;
        Set<Object> distinct = new HashSet<>();
        for (Row r : rows) {
            Object v = r.values()[idx];
            if (v == null) {
                nulls++;
                continue;
            }
            distinct.add(v);
            if (min == null || RowPipeline.compareValues(v, min) < 0) min = v;
            if (max == null || RowPipeline.compareValues(v, max) > 0) max = v;
        }
        return new ColumnStats(min, max, distinct.size(), (double) nulls / rows.size());
    }

    @Override
    public Optional<Row> get(TableId table, RowKey key, Snapshot snapshot) {
        schema(table);
        RowVersion version = visibleVersion(tables.get(table), key, snapshot);
        if (version == null || version.deleted()) return Optional.empty();
        return Optional.of(version.row());
    }

    @Override
    public RowCursor scan(ScanSpecification spec) {
        Schema schema = schema(spec.table());
        List<Row> result = new ArrayList<>();
        for (Row r : visibleRows(spec.table(), spec.snapshot())) {
            if (spec.filter().test(r)) result.add(r);
        }
        return new ListCursor(RowPipeline.apply(schema, spec, result).iterator());
    }

    @Override
    public JoinedRowCursor join(JoinSpecification spec) {
        Schema leftSchema = schema(spec.left());
        Schema rightSchema = schema(spec.right());
        int leftJoinIndex = RowPipeline.columnIndex(leftSchema, spec.joinColumn());
        int rightJoinIndex = RowPipeline.columnIndex(rightSchema, spec.joinColumn());

        List<Row> leftRows = visibleRows(spec.left(), spec.snapshot());
        RowPipeline.sortRows(leftSchema, spec.sort(), leftRows);

        Map<Object, List<Row>> rightByKey = new HashMap<>();
        for (Row r : visibleRows(spec.right(), spec.snapshot())) {
            Object key = r.values()[rightJoinIndex];
            if (key != null) rightByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(r);
        }

        List<JoinedPair> pairs = new ArrayList<>();
        for (Row left : leftRows) {
            if (!spec.filter().test(left)) continue;
            Object key = left.values()[leftJoinIndex];
            if (key == null) continue;
            for (Row right : rightByKey.getOrDefault(key, List.of())) {
                pairs.add(new JoinedPair(left, right));
            }
        }
        return new ListJoinedCursor(pairs);
    }

    @Override
    public void insert(TableId table, Row row) {
        applyVersion(table, row.key(), row, null, Op.INSERT, true);
    }

    @Override
    public void update(TableId table, Row row) {
        applyVersion(table, row.key(), row, null, Op.UPDATE, true);
    }

    @Override
    public void delete(TableId table, RowKey key) {
        applyVersion(table, key, null, null, Op.DELETE, true);
    }

    @Override
    public void apply(Mutation mutation) {
        applyVersion(mutation.table(), mutation.key(), mutation.row(), mutation.xid(), mutation.op(), false);
    }

    private void applyVersion(TableId table, RowKey key, Row row, TxnId xid, Op op, boolean strict) {
        schema(table);
        TableState t = tables.get(table);
        synchronized (t) {
            List<RowVersion> versions = t.rows.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
            RowVersion latest = versions.isEmpty() ? null : versions.get(versions.size() - 1);
            boolean current = latest != null && !latest.deleted();
            long oldBytes = t.rowBytes.getOrDefault(key, 0L);

            if (xid == null) {
                if (strict) {
                    if (op == Op.INSERT && current) {
                        throw new IllegalStateException("duplicate key: " + key.value());
                    }
                    if (op != Op.INSERT && !current) {
                        throw new IllegalStateException("key not found: " + key.value());
                    }
                } else {
                    if (op == Op.INSERT && current) {
                        throw new IllegalStateException("duplicate key: " + key.value());
                    }
                    if (op == Op.DELETE && versions.isEmpty()) return;
                }
                // auto-commit: old versions не нужны ни одному snapshot
                versions.clear();
                if (op == Op.DELETE) {
                    t.rows.remove(key);
                    t.rowBytes.remove(key);
                    bytesUsed.addAndGet(-oldBytes);
                } else {
                    long size = estimateSize(row);
                    versions.add(new RowVersion(null, row, false, size));
                    t.rowBytes.put(key, size);
                    bytesUsed.addAndGet(size - oldBytes);
                }
                return;
            }

            if (op == Op.DELETE) {
                if (versions.isEmpty()) {
                    if (strict) throw new IllegalStateException("key not found: " + key.value());
                    return;
                }
                versions.add(new RowVersion(xid, null, true, 0L));
                return;
            }
            if (op == Op.UPDATE && strict && !current) {
                throw new IllegalStateException("key not found: " + key.value());
            }
            long size = estimateSize(row);
            versions.add(new RowVersion(xid, row, false, size));
            t.rowBytes.put(key, oldBytes + size);
            bytesUsed.addAndGet(size);
        }
    }

    private static RowVersion visibleVersion(TableState t, RowKey key, Snapshot snapshot) {
        List<RowVersion> versions = t.rows.get(key);
        if (versions == null || versions.isEmpty()) return null;
        if (snapshot == null) return versions.get(versions.size() - 1);
        for (int i = versions.size() - 1; i >= 0; i--) {
            RowVersion version = versions.get(i);
            if (version.xid() == null || snapshot.isVisible(version.xid())) return version;
        }
        return null;
    }

    private List<Row> visibleRows(TableId table, Snapshot snapshot) {
        TableState t = tables.get(table);
        List<Row> rows = new ArrayList<>();
        for (RowKey key : t.rows.keySet()) {
            RowVersion version = visibleVersion(t, key, snapshot);
            if (version != null && !version.deleted()) rows.add(version.row());
        }
        return rows;
    }

    // shortcut: concurrent insert параллельно с drain не детерминирован;
    // внешняя сериализация в HybridStorage на время spill
    @Override
    public synchronized RowCursor drain(TableId table) {
        schema(table);
        TableState old = tables.put(table, new TableState());
        List<Row> rows = new ArrayList<>();
        for (RowKey key : old.rows.keySet()) {
            RowVersion version = visibleVersion(old, key, null);
            if (version != null && !version.deleted()) rows.add(version.row());
        }
        bytesUsed.addAndGet(-old.totalBytes());
        return new ListCursor(rows.iterator());
    }

    private static long estimateSize(Row row) {
        long total = estimateValue(row.key().value());
        for (Object v : row.values()) total += estimateValue(v);
        return total;
    }

    private static long estimateValue(Object v) {
        if (v == null) return 0;
        if (v instanceof Integer) return 4;
        if (v instanceof Long) return 8;
        if (v instanceof String s) return 2L * s.length();
        return 8;
    }

    private record RowVersion(TxnId xid, Row row, boolean deleted, long size) {}

    private static final class TableState {
        final ConcurrentMap<RowKey, List<RowVersion>> rows = new ConcurrentHashMap<>();
        final ConcurrentMap<RowKey, Long> rowBytes = new ConcurrentHashMap<>();

        long totalBytes() {
            long sum = 0;
            for (Long v : rowBytes.values()) sum += v;
            return sum;
        }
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

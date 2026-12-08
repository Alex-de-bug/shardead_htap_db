package com.example.dbapp.storage.colstore.impl;

import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnStats;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SegmentId;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import com.example.dbapp.storage.colstore.ColumnStore;
import com.example.dbapp.storage.impl.RowPipeline;
import com.example.dbapp.txn.Snapshot;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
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
import java.util.stream.Stream;

public final class DiskColumnStore implements ColumnStore {

    // shortcut: row-oriented формат на диске; column-major push-down — отдельная оптимизация позже
    private static final byte V_NULL = 0;
    private static final byte V_INT = 1;
    private static final byte V_LONG = 2;
    private static final byte V_STRING = 3;

    private static final String SCHEMA_FILE = "schema.bin";
    private static final String TOMBSTONES_FILE = "tombstones.bin";
    private static final String SEGMENT_PREFIX = "segment-";
    private static final String SEGMENT_SUFFIX = ".bin";

    private final Path dataDir;
    private final ConcurrentMap<TableId, Schema> schemas = new ConcurrentHashMap<>();
    private final ConcurrentMap<TableId, List<SegmentId>> tableSegments = new ConcurrentHashMap<>();
    private final ConcurrentMap<SegmentId, Long> segmentRowCount = new ConcurrentHashMap<>();
    // tombstone(key → maxVisibleSegmentId): скрывает ключ только в сегментах с id <= этого
    private final ConcurrentMap<TableId, ConcurrentMap<RowKey, Long>> tombstones = new ConcurrentHashMap<>();
    private final AtomicLong segmentCounter = new AtomicLong(0);

    public DiskColumnStore(Path dataDir) {
        this.dataDir = dataDir;
        try {
            Files.createDirectories(dataDir);
            recover();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void createTable(TableId table, Schema schema) {
        schemas.put(table, schema);
        try {
            Path tableDir = tableDir(table);
            Files.createDirectories(tableDir);
            writeSchemaFile(tableDir.resolve(SCHEMA_FILE), schema);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void dropTable(TableId table) {
        schemas.remove(table);
        tableSegments.remove(table);
        tombstones.remove(table);
        try {
            deleteRecursively(tableDir(table));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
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
        return tableSegments.getOrDefault(table, List.of())
                .stream()
                .mapToLong(segmentRowCount::get)
                .sum();
    }

    @Override
    public ColumnStats columnStats(TableId table, String column) {
        Schema schema = schema(table);
        int idx = RowPipeline.columnIndex(schema, column);
        List<Row> rows = allRows(table);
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
        Long tombSeg = tombstoneSegment(table, key);
        Row latest = null;
        for (SegmentId seg : tableSegments.getOrDefault(table, List.of())) {
            if (tombSeg != null && seg.value() <= tombSeg) continue;
            for (Row r : readSegment(table, seg)) {
                if (r.key().equals(key)) latest = r;
            }
        }
        return Optional.ofNullable(latest);
    }

    @Override
    public RowCursor scan(ScanSpecification spec) {
        Schema schema = schema(spec.table());
        List<Row> all = new ArrayList<>();
        for (SegmentId seg : tableSegments.getOrDefault(spec.table(), List.of())) {
            for (Row r : readSegment(spec.table(), seg)) {
                Long tombSeg = tombstoneSegment(spec.table(), r.key());
                if (tombSeg != null && seg.value() <= tombSeg) continue;
                if (spec.filter().test(r)) all.add(r);
            }
        }
        return new ListCursor(RowPipeline.apply(schema, spec, all).iterator());
    }

    @Override
    public JoinedRowCursor join(JoinSpecification spec) {
        Schema leftSchema = schema(spec.left());
        Schema rightSchema = schema(spec.right());
        int leftJoinIndex = RowPipeline.columnIndex(leftSchema, spec.joinColumn());
        int rightJoinIndex = RowPipeline.columnIndex(rightSchema, spec.joinColumn());

        List<Row> leftRows = allRows(spec.left());
        RowPipeline.sortRows(leftSchema, spec.sort(), leftRows);

        Map<Object, List<Row>> rightByKey = new HashMap<>();
        for (Row r : allRows(spec.right())) {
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

    private List<Row> allRows(TableId table) {
        List<Row> rows = new ArrayList<>();
        for (SegmentId seg : tableSegments.getOrDefault(table, List.of())) {
            for (Row r : readSegment(table, seg)) {
                Long tombSeg = tombstoneSegment(table, r.key());
                if (tombSeg != null && seg.value() <= tombSeg) continue;
                rows.add(r);
            }
        }
        return rows;
    }

    @Override
    public SegmentId appendSegment(TableId table, RowCursor rows) {
        schema(table);
        List<Row> buffer = new ArrayList<>();
        while (rows.next()) buffer.add(rows.row());

        SegmentId segId = new SegmentId(segmentCounter.incrementAndGet());
        Path file = segmentFile(table, segId);
        writeSegmentFile(file, buffer);
        tableSegments.computeIfAbsent(table, k -> new CopyOnWriteArrayList<>()).add(segId);
        segmentRowCount.put(segId, (long) buffer.size());
        return segId;
    }

    @Override
    public void tombstone(TableId table, RowKey key) {
        schema(table);
        long maxVisible = segmentCounter.get();
        tombstones.computeIfAbsent(table, k -> new ConcurrentHashMap<>()).put(key, maxVisible);
        appendTombstone(table, key, maxVisible);
    }

    private Long tombstoneSegment(TableId table, RowKey key) {
        ConcurrentMap<RowKey, Long> map = tombstones.get(table);
        return map == null ? null : map.get(key);
    }

    private Path tableDir(TableId table) {
        return dataDir.resolve(table.name());
    }

    private Path segmentFile(TableId table, SegmentId seg) {
        return tableDir(table).resolve(SEGMENT_PREFIX + seg.value() + SEGMENT_SUFFIX);
    }

    private void writeSegmentFile(Path file, List<Row> rows) {
        try {
            Files.createDirectories(file.getParent());
            try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                 DataOutputStream out = new DataOutputStream(baos)) {
                out.writeInt(rows.size());
                for (Row r : rows) {
                    writeValue(out, r.key().value());
                    out.writeInt(r.values().length);
                    for (Object v : r.values()) writeValue(out, v);
                }
                Files.write(file, baos.toByteArray());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private List<Row> readSegment(TableId table, SegmentId seg) {
        Path file = segmentFile(table, seg);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(file)))) {
            int n = in.readInt();
            List<Row> rows = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                RowKey key = new RowKey(readValue(in));
                int cols = in.readInt();
                Object[] values = new Object[cols];
                for (int j = 0; j < cols; j++) values[j] = readValue(in);
                rows.add(new Row(key, values));
            }
            return rows;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void writeSchemaFile(Path file, Schema schema) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(schema.columns().size());
            for (Column c : schema.columns()) {
                out.writeUTF(c.name());
                out.writeByte(c.type().ordinal());
            }
            out.writeInt(schema.pkIndex());
            out.writeInt(schema.shardKeyIndex());
            Files.write(file, baos.toByteArray());
        }
    }

    private Schema readSchemaFile(Path file) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(file)))) {
            int n = in.readInt();
            List<Column> cols = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                String name = in.readUTF();
                ColumnType type = ColumnType.values()[in.readByte()];
                cols.add(new Column(name, type));
            }
            int pk = in.readInt();
            int sk = in.readInt();
            return new Schema(cols, pk, sk);
        }
    }

    private void appendTombstone(TableId table, RowKey key, long maxVisibleSegmentId) {
        Path file = tableDir(table).resolve(TOMBSTONES_FILE);
        try {
            Files.createDirectories(file.getParent());
            try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                 DataOutputStream out = new DataOutputStream(baos)) {
                writeValue(out, key.value());
                out.writeLong(maxVisibleSegmentId);
                Files.write(file, baos.toByteArray(),
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void recover() throws IOException {
        try (Stream<Path> dirs = Files.list(dataDir)) {
            dirs.filter(Files::isDirectory).forEach(this::recoverTable);
        }
    }

    private void recoverTable(Path tableDir) {
        try {
            Path schemaFile = tableDir.resolve(SCHEMA_FILE);
            if (!Files.exists(schemaFile)) return;
            TableId tid = new TableId(tableDir.getFileName().toString());
            schemas.put(tid, readSchemaFile(schemaFile));
            recoverSegments(tid, tableDir);
            recoverTombstones(tid, tableDir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void recoverSegments(TableId tid, Path tableDir) throws IOException {
        List<SegmentId> segs = new ArrayList<>();
        try (Stream<Path> files = Files.list(tableDir)) {
            files.filter(p -> {
                String n = p.getFileName().toString();
                return n.startsWith(SEGMENT_PREFIX) && n.endsWith(SEGMENT_SUFFIX);
            }).forEach(p -> {
                String n = p.getFileName().toString();
                long id = Long.parseLong(n.substring(SEGMENT_PREFIX.length(), n.length() - SEGMENT_SUFFIX.length()));
                SegmentId segId = new SegmentId(id);
                segs.add(segId);
                segmentCounter.accumulateAndGet(id, Math::max);
                try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(p)))) {
                    segmentRowCount.put(segId, (long) in.readInt());
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        segs.sort((a, b) -> Long.compare(a.value(), b.value()));
        if (!segs.isEmpty()) tableSegments.put(tid, new CopyOnWriteArrayList<>(segs));
    }

    private void recoverTombstones(TableId tid, Path tableDir) throws IOException {
        Path file = tableDir.resolve(TOMBSTONES_FILE);
        if (!Files.exists(file)) return;
        ConcurrentMap<RowKey, Long> map = new ConcurrentHashMap<>();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(file)))) {
            while (in.available() > 0) {
                RowKey key = new RowKey(readValue(in));
                long maxVisible = in.readLong();
                // последняя запись выигрывает — tombstone мог быть обновлён после нового spill
                map.merge(key, maxVisible, Math::max);
            }
        }
        tombstones.put(tid, map);
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        Files.walkFileTree(dir, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }
            @Override
            public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                Files.delete(d);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static void writeValue(DataOutputStream out, Object v) throws IOException {
        if (v == null) { out.writeByte(V_NULL); }
        else if (v instanceof Integer i) { out.writeByte(V_INT); out.writeInt(i); }
        else if (v instanceof Long l) { out.writeByte(V_LONG); out.writeLong(l); }
        else if (v instanceof String s) { out.writeByte(V_STRING); out.writeUTF(s); }
        else throw new UnsupportedOperationException("unsupported type " + v.getClass());
    }

    private static Object readValue(DataInputStream in) throws IOException {
        byte tag = in.readByte();
        return switch (tag) {
            case V_NULL -> null;
            case V_INT -> in.readInt();
            case V_LONG -> in.readLong();
            case V_STRING -> in.readUTF();
            default -> throw new IllegalStateException("unknown value tag " + tag);
        };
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

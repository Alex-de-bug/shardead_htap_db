package com.example.dbapp.storage.spill.impl;

import com.example.dbapp.common.Row;
import com.example.dbapp.common.SegmentId;
import com.example.dbapp.common.TableId;
import com.example.dbapp.storage.Catalog;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.RowDrain;
import com.example.dbapp.storage.SegmentWriter;
import com.example.dbapp.storage.spill.SpillWorker;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.WalWriter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public final class SpillWorkerImpl implements SpillWorker {

    private final RowDrain source;
    private final SegmentWriter sink;
    private final WalWriter wal;
    private final Catalog catalog;

    public SpillWorkerImpl(RowDrain source, SegmentWriter sink, WalWriter wal, Catalog catalog) {
        this.source = source;
        this.sink = sink;
        this.wal = wal;
        this.catalog = catalog;
    }

    @Override
    public void spill(TableId table) {
        catalog.schema(table);

        // shortcut: rule of three — ListRowCursor дублируется, вынести в storage/impl/ позже
        List<Row> rows = new ArrayList<>();
        try (RowCursor c = source.drain(table)) {
            while (c.next()) rows.add(c.row());
        }
        if (rows.isEmpty()) return;

        SegmentId segId;
        try (RowCursor fresh = new ListRowCursor(rows.iterator())) {
            segId = sink.appendSegment(table, fresh);
        }
        wal.append(new WalRecord.SpillMark(table, segId));
        wal.fsync();
    }

    @Override
    public void spillAll() {
        for (TableId t : catalog.tables()) {
            spill(t);
        }
    }

    private static final class ListRowCursor implements RowCursor {
        private final Iterator<Row> it;
        private Row current;
        private boolean closed;

        ListRowCursor(Iterator<Row> it) { this.it = it; }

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

package com.example.dbapp.query.impl;

import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import com.example.dbapp.query.Planner;
import com.example.dbapp.query.QueryEngine;
import com.example.dbapp.query.impl.plan.Comparison;
import com.example.dbapp.query.impl.plan.CreateTablePlan;
import com.example.dbapp.query.impl.plan.DeletePlan;
import com.example.dbapp.query.impl.plan.Equality;
import com.example.dbapp.query.impl.plan.InsertPlan;
import com.example.dbapp.query.impl.plan.JoinPlan;
import com.example.dbapp.query.impl.plan.ScanPlan;
import com.example.dbapp.query.impl.plan.UpdatePlan;
import com.example.dbapp.storage.HybridStorage;
import com.example.dbapp.storage.JoinSpecification;
import com.example.dbapp.storage.JoinedRowCursor;
import com.example.dbapp.storage.RowCursor;
import com.example.dbapp.storage.ScanSpecification;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

public final class LocalQueryEngine implements QueryEngine {

    private final Planner planner;
    private final HybridStorage storage;

    public LocalQueryEngine(Planner planner, HybridStorage storage) {
        this.planner = planner;
        this.storage = storage;
    }

    @Override
    public RowCursor execute(String sql) {
        return run(planner.plan(sql));
    }

    @Override
    public RowCursor run(PhysicalPlan plan) {
        if (plan instanceof CreateTablePlan ctp) {
            storage.createTable(ctp.table(), ctp.schema());
            return new EmptyCursor(0);
        }
        if (plan instanceof InsertPlan ip) {
            Schema schema = storage.schema(ip.table());
            Object pk = ip.values()[schema.pkIndex()];
            storage.insert(ip.table(), new Row(new RowKey(pk), ip.values()));
            return new EmptyCursor(1);
        }
        if (plan instanceof JoinPlan jp) {
            Schema leftSchema = storage.schema(jp.left());
            storage.schema(jp.right());
            Predicate<Row> filter = jp.where() == null ? r -> true : asPredicate(leftSchema, jp.where());
            JoinedRowCursor joined = storage.join(JoinSpecification.builder(jp.left(), jp.right(), jp.joinColumn())
                    .filter(filter)
                    .sort(jp.sort())
                    .build());
            return new JoinedToRowCursor(joined);
        }
        if (plan instanceof ScanPlan sp) {
            Schema schema = storage.schema(sp.table());
            Predicate<Row> filter = sp.where() == null ? r -> true : asPredicate(schema, sp.where());
            return storage.scan(ScanSpecification.builder(sp.table())
                    .filter(filter)
                    .projection(sp.projection())
                    .sort(sp.sort())
                    .groupBy(sp.groupBy())
                    .aggregates(sp.aggregates())
                    .build());
        }
        if (plan instanceof UpdatePlan up) {
            Schema schema = storage.schema(up.table());
            Predicate<Row> whereFilter = asPredicate(schema, up.where());
            List<Row> matching = collectMatching(up.table(), whereFilter);
            for (Row r : matching) {
                storage.update(up.table(), applyAssignments(r, schema, up.assignments()));
            }
            return new EmptyCursor(matching.size());
        }
        if (plan instanceof DeletePlan dp) {
            Schema schema = storage.schema(dp.table());
            Predicate<Row> whereFilter = asPredicate(schema, dp.where());
            List<Row> matching = collectMatching(dp.table(), whereFilter);
            for (Row r : matching) {
                storage.delete(dp.table(), r.key());
            }
            return new EmptyCursor(matching.size());
        }
        throw new UnsupportedOperationException("plan not supported yet: " + plan.getClass().getSimpleName());
    }

    private List<Row> collectMatching(TableId table, Predicate<Row> filter) {
        List<Row> out = new ArrayList<>();
        try (RowCursor c = storage.scan(ScanSpecification.builder(table).filter(filter).build())) {
            while (c.next()) out.add(c.row());
        }
        return out;
    }

    // shortcut: UPDATE SET pk = ... не поддерживается (меняет identity строки)
    private Row applyAssignments(Row original, Schema schema, List<Equality> assignments) {
        Object[] newValues = original.values().clone();
        for (Equality eq : assignments) {
            int idx = columnIndex(schema, eq.column());
            if (idx == schema.pkIndex()) {
                throw new UnsupportedOperationException("UPDATE SET on PK column not supported");
            }
            newValues[idx] = eq.value();
        }
        return new Row(original.key(), newValues);
    }

    private Predicate<Row> asPredicate(Schema schema, Comparison comparison) {
        int idx = columnIndex(schema, comparison.column());
        return r -> comparison.op().test(r.values()[idx], comparison.value());
    }

    private static int columnIndex(Schema schema, String column) {
        for (int i = 0; i < schema.columns().size(); i++) {
            if (schema.columns().get(i).name().equals(column)) return i;
        }
        throw new IllegalArgumentException("unknown column: " + column);
    }

    private static final class JoinedToRowCursor implements RowCursor {
        private final JoinedRowCursor source;
        private Row current;

        JoinedToRowCursor(JoinedRowCursor source) { this.source = source; }

        @Override public boolean next() {
            if (!source.next()) { current = null; return false; }
            Row left = source.left();
            Row right = source.right();
            Object[] values = new Object[left.values().length + right.values().length];
            System.arraycopy(left.values(), 0, values, 0, left.values().length);
            System.arraycopy(right.values(), 0, values, left.values().length, right.values().length);
            current = new Row(left.key(), values);
            return true;
        }
        @Override public Row row() {
            if (current == null) throw new IllegalStateException("call next() first");
            return current;
        }
        @Override public void close() { source.close(); }
    }

    private static final class EmptyCursor implements RowCursor {
        private final int rowsAffected;

        EmptyCursor(int rowsAffected) { this.rowsAffected = rowsAffected; }

        @Override public boolean next() { return false; }
        @Override public Row row() { throw new IllegalStateException("empty cursor"); }
        @Override public int rowsAffected() { return rowsAffected; }
        @Override public void close() { }
    }
}

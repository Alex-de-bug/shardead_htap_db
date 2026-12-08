package com.example.dbapp.storage.impl;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.AggregateFunction;
import com.example.dbapp.common.Direction;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.storage.ScanSpecification;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class RowPipeline {

    private RowPipeline() {}

    public static List<Row> apply(Schema schema, ScanSpecification spec, List<Row> rows) {
        int[] projectionIndexes = projectionIndexes(schema, spec.projection());
        int[] groupIndexes = groupIndexes(schema, spec.groupBy());
        int[] aggregateIndexes = aggregateIndexes(schema, spec.aggregates());
        sortRows(schema, spec.sort(), rows);
        if (!spec.aggregates().isEmpty()) {
            return aggregate(rows, groupIndexes, aggregateIndexes, spec.aggregates());
        }
        if (projectionIndexes != null) return project(rows, projectionIndexes);
        return rows;
    }

    public static void sortRows(Schema schema, List<SortKey> sort, List<Row> rows) {
        int[] indexes = sortIndexes(schema, sort);
        rows.sort(rowComparator(indexes, sort));
    }

    public static int columnIndex(Schema schema, String column) {
        for (int i = 0; i < schema.columns().size(); i++) {
            if (schema.columns().get(i).name().equals(column)) return i;
        }
        throw new IllegalArgumentException("unknown column: " + column);
    }

    private static int[] projectionIndexes(Schema schema, List<String> projection) {
        if (projection.isEmpty()) return null;
        int[] indexes = new int[projection.size()];
        for (int i = 0; i < projection.size(); i++) {
            indexes[i] = columnIndex(schema, projection.get(i));
        }
        return indexes;
    }

    private static int[] sortIndexes(Schema schema, List<SortKey> sort) {
        int[] indexes = new int[sort.size()];
        for (int i = 0; i < sort.size(); i++) {
            indexes[i] = columnIndex(schema, sort.get(i).column());
        }
        return indexes;
    }

    private static int[] groupIndexes(Schema schema, List<String> groupBy) {
        int[] indexes = new int[groupBy.size()];
        for (int i = 0; i < groupBy.size(); i++) {
            indexes[i] = columnIndex(schema, groupBy.get(i));
        }
        return indexes;
    }

    private static int[] aggregateIndexes(Schema schema, List<Aggregate> aggregates) {
        int[] indexes = new int[aggregates.size()];
        for (int i = 0; i < aggregates.size(); i++) {
            String column = aggregates.get(i).column();
            indexes[i] = column == null ? -1 : columnIndex(schema, column);
        }
        return indexes;
    }

    private static List<Row> aggregate(List<Row> rows, int[] groupIndexes, int[] aggregateIndexes,
                                       List<Aggregate> aggregates) {
        Map<List<Object>, Accumulator[]> groups = new LinkedHashMap<>();
        for (Row r : rows) {
            List<Object> key = new ArrayList<>(groupIndexes.length);
            for (int idx : groupIndexes) key.add(r.values()[idx]);
            Accumulator[] accs = groups.computeIfAbsent(key, k -> newAccumulators(aggregates));
            for (int i = 0; i < accs.length; i++) {
                Object value = aggregateIndexes[i] < 0 ? null : r.values()[aggregateIndexes[i]];
                accs[i].add(value, aggregateIndexes[i] < 0);
            }
        }
        if (groups.isEmpty() && groupIndexes.length == 0) {
            groups.put(List.of(), newAccumulators(aggregates));
        }
        List<Row> out = new ArrayList<>(groups.size());
        int groupNo = 0;
        for (Map.Entry<List<Object>, Accumulator[]> e : groups.entrySet()) {
            Object[] values = new Object[e.getKey().size() + e.getValue().length];
            int p = 0;
            for (Object k : e.getKey()) values[p++] = k;
            for (Accumulator acc : e.getValue()) values[p++] = acc.result();
            out.add(new Row(new RowKey(groupNo++), values));
        }
        return out;
    }

    private static Accumulator[] newAccumulators(List<Aggregate> aggregates) {
        Accumulator[] accs = new Accumulator[aggregates.size()];
        for (int i = 0; i < aggregates.size(); i++) {
            accs[i] = new Accumulator(aggregates.get(i).function());
        }
        return accs;
    }

    private static Comparator<Row> rowComparator(int[] indexes, List<SortKey> sort) {
        if (indexes.length == 0) return (a, b) -> 0;
        return (a, b) -> {
            for (int i = 0; i < indexes.length; i++) {
                int cmp = compareValues(a.values()[indexes[i]], b.values()[indexes[i]]);
                if (cmp != 0) return sort.get(i).direction() == Direction.ASC ? cmp : -cmp;
            }
            return 0;
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public static int compareValues(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue());
        }
        return ((Comparable) a).compareTo(b);
    }

    private static List<Row> project(List<Row> rows, int[] indexes) {
        List<Row> projected = new ArrayList<>(rows.size());
        for (Row r : rows) {
            Object[] values = new Object[indexes.length];
            for (int i = 0; i < indexes.length; i++) values[i] = r.values()[indexes[i]];
            projected.add(new Row(r.key(), values));
        }
        return projected;
    }

    private static final class Accumulator {
        private final AggregateFunction function;
        private long count;
        private long longSum;
        private double doubleSum;
        private boolean sawDouble;
        private boolean any;
        private Object min;
        private Object max;

        Accumulator(AggregateFunction function) { this.function = function; }

        void add(Object value, boolean star) {
            if (function == AggregateFunction.COUNT && star) {
                count++;
                return;
            }
            if (value == null) return;
            any = true;
            switch (function) {
                case COUNT -> count++;
                case SUM -> addNumber(value);
                case AVG -> { addNumber(value); count++; }
                case MIN -> { if (min == null || compareValues(value, min) < 0) min = value; }
                case MAX -> { if (max == null || compareValues(value, max) > 0) max = value; }
            }
        }

        private void addNumber(Object value) {
            if (value instanceof Double || value instanceof Float) {
                sawDouble = true;
                doubleSum += ((Number) value).doubleValue();
            } else if (value instanceof Number n) {
                longSum += n.longValue();
                doubleSum += n.doubleValue();
            } else {
                throw new IllegalArgumentException("not numeric: " + value);
            }
        }

        Object result() {
            return switch (function) {
                case COUNT -> count;
                case SUM -> any ? (sawDouble ? (Object) doubleSum : (Object) longSum) : null;
                case AVG -> any ? (Object) (doubleSum / count) : null;
                case MIN -> min;
                case MAX -> max;
            };
        }
    }
}

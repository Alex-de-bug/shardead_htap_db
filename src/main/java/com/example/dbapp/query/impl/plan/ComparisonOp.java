package com.example.dbapp.query.impl.plan;

public enum ComparisonOp {
    EQ,
    NE,
    GT,
    GE,
    LT,
    LE;

    public boolean test(Object actual, Object expected) {
        if (actual == null || expected == null) return false;
        int cmp = compareValues(actual, expected);
        return switch (this) {
            case EQ -> cmp == 0;
            case NE -> cmp != 0;
            case GT -> cmp > 0;
            case GE -> cmp >= 0;
            case LT -> cmp < 0;
            case LE -> cmp <= 0;
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareValues(Object a, Object b) {
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue());
        }
        return ((Comparable) a).compareTo(b);
    }
}

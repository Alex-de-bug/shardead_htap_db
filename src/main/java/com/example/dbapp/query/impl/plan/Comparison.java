package com.example.dbapp.query.impl.plan;

public record Comparison(String column, ComparisonOp op, Object value) {
    public Comparison {
        if (column == null || column.isBlank()) {
            throw new IllegalArgumentException("column is required");
        }
        if (op == null) {
            throw new IllegalArgumentException("comparison operator is required");
        }
        if (value == null) {
            throw new IllegalArgumentException("comparison value is required");
        }
    }
}

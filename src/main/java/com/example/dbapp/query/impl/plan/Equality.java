package com.example.dbapp.query.impl.plan;

public record Equality(String column, Object value) {
    public Equality {
        if (column == null || column.isBlank()) {
            throw new IllegalArgumentException("column is required");
        }
    }
}

package com.example.dbapp.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public record SqlResult(List<String> columns, List<List<Object>> rows, int rowsAffected) {
    public SqlResult {
        columns = columns == null ? List.of() : List.copyOf(columns);
        if (rows == null) {
            rows = List.of();
        } else {
            List<List<Object>> copy = new ArrayList<>(rows.size());
            for (List<Object> row : rows) {
                copy.add(Collections.unmodifiableList(new ArrayList<>(row)));
            }
            rows = Collections.unmodifiableList(copy);
        }
        if (rowsAffected < 0) {
            throw new IllegalArgumentException("rowsAffected must be >= 0");
        }
    }

    public static SqlResult empty() {
        return new SqlResult(List.of(), List.of(), 0);
    }
}

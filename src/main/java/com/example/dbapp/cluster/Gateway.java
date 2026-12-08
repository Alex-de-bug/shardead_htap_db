package com.example.dbapp.cluster;

import com.example.dbapp.storage.RowCursor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public interface Gateway {

    RowCursor execute(String sql);

    default SqlResult executeWithMetadata(String sql) {
        try (RowCursor cursor = execute(sql)) {
            List<List<Object>> rows = new ArrayList<>();
            while (cursor.next()) {
                rows.add(new ArrayList<>(Arrays.asList(cursor.row().values())));
            }
            return new SqlResult(List.of(), rows, cursor.rowsAffected());
        }
    }
}

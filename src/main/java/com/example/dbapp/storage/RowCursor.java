package com.example.dbapp.storage;

import com.example.dbapp.common.Row;

public interface RowCursor extends AutoCloseable {

    boolean next();

    Row row();

    default int rowsAffected() {
        return 0;
    }

    @Override
    void close();
}

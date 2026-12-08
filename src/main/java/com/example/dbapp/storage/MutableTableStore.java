package com.example.dbapp.storage;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.TableId;

public interface MutableTableStore extends TableStore {

    void insert(TableId table, Row row);

    void update(TableId table, Row row);

    void delete(TableId table, RowKey key);

    default void apply(Mutation mutation) {
        boolean present = get(mutation.table(), mutation.key()).isPresent();
        switch (mutation.op()) {
            case INSERT, UPDATE -> {
                if (present) update(mutation.table(), mutation.row());
                else insert(mutation.table(), mutation.row());
            }
            case DELETE -> {
                if (present) delete(mutation.table(), mutation.key());
            }
        }
    }
}

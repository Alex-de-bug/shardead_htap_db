package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;

public record InsertPlan(TableId table, Object[] values) implements PhysicalPlan {
    public InsertPlan {
        if (table == null || values == null) {
            throw new IllegalArgumentException("table and values are required");
        }
    }
}

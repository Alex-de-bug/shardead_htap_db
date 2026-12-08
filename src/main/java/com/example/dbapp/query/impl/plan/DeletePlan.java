package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;

public record DeletePlan(TableId table, Comparison where) implements PhysicalPlan {
    public DeletePlan {
        if (table == null) throw new IllegalArgumentException("table is required");
        if (where == null) {
            throw new IllegalArgumentException("DELETE requires WHERE clause (safety guard)");
        }
    }
}

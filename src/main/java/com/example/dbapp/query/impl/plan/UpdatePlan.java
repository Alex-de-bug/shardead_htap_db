package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import java.util.List;

public record UpdatePlan(TableId table, List<Equality> assignments, Comparison where) implements PhysicalPlan {
    public UpdatePlan {
        if (table == null) throw new IllegalArgumentException("table is required");
        if (assignments == null || assignments.isEmpty()) {
            throw new IllegalArgumentException("UPDATE requires at least one assignment");
        }
        if (where == null) {
            throw new IllegalArgumentException("UPDATE requires WHERE clause (safety guard)");
        }
        assignments = List.copyOf(assignments);
    }
}

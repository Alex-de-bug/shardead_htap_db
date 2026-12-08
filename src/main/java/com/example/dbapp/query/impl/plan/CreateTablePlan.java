package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.Schema;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;

public record CreateTablePlan(TableId table, Schema schema) implements PhysicalPlan {
    public CreateTablePlan {
        if (table == null || schema == null) {
            throw new IllegalArgumentException("table and schema are required");
        }
    }
}

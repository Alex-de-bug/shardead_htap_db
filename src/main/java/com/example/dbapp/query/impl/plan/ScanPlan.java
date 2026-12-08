package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import java.util.List;

public record ScanPlan(
        TableId table,
        List<String> projection,
        Comparison where,
        List<SortKey> sort,
        List<String> groupBy,
        List<Aggregate> aggregates
) implements PhysicalPlan {
    public ScanPlan {
        if (table == null) {
            throw new IllegalArgumentException("table is required");
        }
        projection = projection == null ? List.of() : List.copyOf(projection);
        sort = sort == null ? List.of() : List.copyOf(sort);
        groupBy = groupBy == null ? List.of() : List.copyOf(groupBy);
        aggregates = aggregates == null ? List.of() : List.copyOf(aggregates);
    }

    public ScanPlan(TableId table) {
        this(table, List.of(), null, List.of(), List.of(), List.of());
    }

    public ScanPlan(TableId table, Comparison where) {
        this(table, List.of(), where, List.of(), List.of(), List.of());
    }

    public ScanPlan(TableId table, List<String> projection, Comparison where, List<SortKey> sort) {
        this(table, projection, where, sort, List.of(), List.of());
    }
}

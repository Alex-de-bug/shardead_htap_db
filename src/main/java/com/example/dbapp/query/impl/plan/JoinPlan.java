package com.example.dbapp.query.impl.plan;

import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import java.util.List;

public record JoinPlan(
        TableId left,
        TableId right,
        String joinColumn,
        Comparison where,
        List<SortKey> sort
) implements PhysicalPlan {
    public JoinPlan {
        if (left == null || right == null) {
            throw new IllegalArgumentException("left and right tables are required");
        }
        if (joinColumn == null || joinColumn.isBlank()) {
            throw new IllegalArgumentException("joinColumn is required");
        }
        sort = sort == null ? List.of() : List.copyOf(sort);
    }
}

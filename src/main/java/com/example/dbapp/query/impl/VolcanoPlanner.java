package com.example.dbapp.query.impl;

import com.example.dbapp.query.PhysicalPlan;
import com.example.dbapp.query.Planner;

public final class VolcanoPlanner implements Planner {

    private final SimpleSqlParser parser;

    public VolcanoPlanner() {
        this(new SimpleSqlParser());
    }

    public VolcanoPlanner(SimpleSqlParser parser) {
        this.parser = parser;
    }

    @Override
    public PhysicalPlan plan(String sql) {
        return parser.parse(sql);
    }
}

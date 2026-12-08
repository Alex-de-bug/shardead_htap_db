package com.example.dbapp.cluster.impl;

import com.example.dbapp.cluster.Gateway;
import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.RpcTransport;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.cluster.SqlResult;
import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.ShardKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import com.example.dbapp.query.QueryEngine;
import com.example.dbapp.query.impl.SimpleSqlParser;
import com.example.dbapp.query.impl.plan.Comparison;
import com.example.dbapp.query.impl.plan.ComparisonOp;
import com.example.dbapp.query.impl.plan.CreateTablePlan;
import com.example.dbapp.query.impl.plan.DeletePlan;
import com.example.dbapp.query.impl.plan.InsertPlan;
import com.example.dbapp.query.impl.plan.JoinPlan;
import com.example.dbapp.query.impl.plan.ScanPlan;
import com.example.dbapp.query.impl.plan.UpdatePlan;
import com.example.dbapp.storage.Catalog;
import com.example.dbapp.storage.RowCursor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public final class LocalGateway implements Gateway {

    private final ShardRouter router;
    private final QueryEngine engine;
    private final NodeRef self;
    private final RpcTransport rpc;
    private final Catalog catalog;
    private final SimpleSqlParser parser;

    public LocalGateway(ShardRouter router, QueryEngine engine, NodeRef self,
                        RpcTransport rpc, Catalog catalog) {
        this.router = router;
        this.engine = engine;
        this.self = self;
        this.rpc = rpc;
        this.catalog = catalog;
        this.parser = new SimpleSqlParser();
    }

    @Override
    public RowCursor execute(String sql) {
        PhysicalPlan plan = parser.parse(sql);
        Route route = route(plan);
        if (route.remote()) {
            return new MaterializedCursor(rpc.execute(route.target(), sql));
        }
        return engine.run(plan);
    }

    @Override
    public SqlResult executeWithMetadata(String sql) {
        PhysicalPlan plan = parser.parse(sql);
        Route route = route(plan);
        if (route.remote()) {
            return rpc.execute(route.target(), sql);
        }
        try (RowCursor cursor = engine.run(plan)) {
            List<List<Object>> rows = new ArrayList<>();
            while (cursor.next()) {
                rows.add(new ArrayList<>(Arrays.asList(cursor.row().values())));
            }
            return new SqlResult(columnsOf(plan), rows, cursor.rowsAffected());
        }
    }

    private Route route(PhysicalPlan plan) {
        TableId table = tableOf(plan);
        if (table == null) return Route.LOCAL;
        Object shardValue = shardValueOf(plan, table);
        if (shardValue == null) {
            if (allLocal()) return Route.LOCAL;
            throw new IllegalArgumentException(
                    "cross-shard SQL is not supported in MVP; add WHERE shardKey = ...");
        }
        ShardId shard = router.locate(new ShardKey(shardValue));
        NodeRef leader = router.leaderOf(shard);
        return leader.equals(self) ? Route.LOCAL : new Route(true, leader);
    }

    private boolean allLocal() {
        if (router instanceof StaticShardRouter staticRouter) {
            return staticRouter.allShardsLocal();
        }
        return false;
    }

    private TableId tableOf(PhysicalPlan plan) {
        if (plan instanceof InsertPlan p) return p.table();
        if (plan instanceof ScanPlan p) return p.table();
        if (plan instanceof UpdatePlan p) return p.table();
        if (plan instanceof DeletePlan p) return p.table();
        if (plan instanceof JoinPlan p) return p.left();
        if (plan instanceof CreateTablePlan) return null;
        return null;
    }

    private Comparison whereOf(PhysicalPlan plan) {
        if (plan instanceof ScanPlan p) return p.where();
        if (plan instanceof UpdatePlan p) return p.where();
        if (plan instanceof DeletePlan p) return p.where();
        if (plan instanceof JoinPlan p) return p.where();
        return null;
    }

    private Object shardValueOf(PhysicalPlan plan, TableId table) {
        Schema schema = catalog.schema(table);
        if (plan instanceof InsertPlan insert) {
            return insert.values()[schema.shardKeyIndex()];
        }
        Comparison where = whereOf(plan);
        if (where == null || where.op() != ComparisonOp.EQ) return null;
        int index = columnIndex(schema, where.column());
        return index == schema.shardKeyIndex() ? where.value() : null;
    }

    private List<String> columnsOf(PhysicalPlan plan) {
        if (plan instanceof ScanPlan scan) {
            Schema schema = catalog.schema(scan.table());
            List<String> columns = new ArrayList<>();
            if (!scan.aggregates().isEmpty()) {
                columns.addAll(scan.groupBy());
                for (Aggregate aggregate : scan.aggregates()) {
                    columns.add(aggregateName(aggregate));
                }
            } else if (!scan.projection().isEmpty()) {
                columns.addAll(scan.projection());
            } else {
                for (var column : schema.columns()) columns.add(column.name());
            }
            return columns;
        }
        if (plan instanceof JoinPlan join) {
            List<String> columns = new ArrayList<>();
            for (var column : catalog.schema(join.left()).columns()) columns.add(column.name());
            for (var column : catalog.schema(join.right()).columns()) columns.add(column.name());
            return columns;
        }
        return List.of();
    }

    private static String aggregateName(Aggregate aggregate) {
        if (aggregate.alias() != null) return aggregate.alias();
        String column = aggregate.column() == null ? "*" : aggregate.column();
        return aggregate.function().name().toLowerCase() + "(" + column + ")";
    }

    private static int columnIndex(Schema schema, String column) {
        for (int i = 0; i < schema.columns().size(); i++) {
            if (schema.columns().get(i).name().equals(column)) return i;
        }
        throw new IllegalArgumentException("unknown column: " + column);
    }

    private record Route(boolean remote, NodeRef target) {
        static final Route LOCAL = new Route(false, null);
    }

    private static final class MaterializedCursor implements RowCursor {
        private final List<List<Object>> rows;
        private final int rowsAffected;
        private int position = -1;
        private List<Object> current;
        private boolean closed;

        MaterializedCursor(SqlResult result) {
            this.rows = result.rows();
            this.rowsAffected = result.rowsAffected();
        }

        @Override public boolean next() {
            if (closed) throw new IllegalStateException("cursor closed");
            position++;
            if (position < rows.size()) {
                current = rows.get(position);
                return true;
            }
            current = null;
            return false;
        }

        @Override public Row row() {
            if (closed) throw new IllegalStateException("cursor closed");
            if (current == null) throw new IllegalStateException("call next() first");
            return new Row(new RowKey(position), current.toArray());
        }

        @Override public int rowsAffected() { return rowsAffected; }

        @Override public void close() { closed = true; }
    }
}

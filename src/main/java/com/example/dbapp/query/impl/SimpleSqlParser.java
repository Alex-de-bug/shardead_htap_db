package com.example.dbapp.query.impl;

import com.example.dbapp.common.Aggregate;
import com.example.dbapp.common.AggregateFunction;
import com.example.dbapp.common.Column;
import com.example.dbapp.common.ColumnType;
import com.example.dbapp.common.Direction;
import com.example.dbapp.common.Schema;
import com.example.dbapp.common.SortKey;
import com.example.dbapp.common.TableId;
import com.example.dbapp.query.PhysicalPlan;
import com.example.dbapp.query.impl.plan.Comparison;
import com.example.dbapp.query.impl.plan.ComparisonOp;
import com.example.dbapp.query.impl.plan.CreateTablePlan;
import com.example.dbapp.query.impl.plan.DeletePlan;
import com.example.dbapp.query.impl.plan.Equality;
import com.example.dbapp.query.impl.plan.InsertPlan;
import com.example.dbapp.query.impl.plan.JoinPlan;
import com.example.dbapp.query.impl.plan.ScanPlan;
import com.example.dbapp.query.impl.plan.UpdatePlan;
import java.util.ArrayList;
import java.util.List;

public final class SimpleSqlParser {

    public PhysicalPlan parse(String sql) {
        List<String> tokens = tokenize(sql);
        if (tokens.isEmpty()) throw new IllegalArgumentException("empty sql");
        String head = tokens.get(0).toUpperCase();
        return switch (head) {
            case "CREATE" -> parseCreateTable(tokens);
            case "INSERT" -> parseInsert(tokens);
            case "SELECT" -> parseSelect(tokens);
            case "UPDATE" -> parseUpdate(tokens);
            case "DELETE" -> parseDelete(tokens);
            default -> throw new UnsupportedOperationException("statement not supported yet: " + head);
        };
    }

    private PhysicalPlan parseCreateTable(List<String> tokens) {
        int i = 1;
        requireKw(tokens, i++, "TABLE");
        String tableName = requireIdent(tokens, i++);
        require(tokens, i++, "(");
        List<Column> cols = new ArrayList<>();
        int pkIndex = -1, shardKeyIndex = -1;
        while (i < tokens.size() && !")".equals(tokens.get(i))) {
            String colName = requireIdent(tokens, i++);
            ColumnType type = parseType(tokens.get(i++));
            while (i < tokens.size() && !",".equals(tokens.get(i)) && !")".equals(tokens.get(i))) {
                String mod = tokens.get(i++).toUpperCase();
                switch (mod) {
                    case "PK" -> pkIndex = cols.size();
                    case "SHARD", "SHARDKEY" -> shardKeyIndex = cols.size();
                    default -> throw new IllegalArgumentException("unknown column modifier: " + mod);
                }
            }
            cols.add(new Column(colName, type));
            if (i < tokens.size() && ",".equals(tokens.get(i))) i++;
        }
        require(tokens, i, ")");
        if (pkIndex == -1) {
            throw new IllegalArgumentException("CREATE TABLE requires one column marked PK");
        }
        if (shardKeyIndex == -1) shardKeyIndex = pkIndex;
        return new CreateTablePlan(new TableId(tableName), new Schema(cols, pkIndex, shardKeyIndex));
    }

    private PhysicalPlan parseInsert(List<String> tokens) {
        int i = 1;
        requireKw(tokens, i++, "INTO");
        String tableName = requireIdent(tokens, i++);
        requireKw(tokens, i++, "VALUES");
        require(tokens, i++, "(");
        List<Object> values = new ArrayList<>();
        while (i < tokens.size() && !")".equals(tokens.get(i))) {
            values.add(parseLiteral(tokens.get(i++)));
            if (i < tokens.size() && ",".equals(tokens.get(i))) i++;
        }
        require(tokens, i, ")");
        return new InsertPlan(new TableId(tableName), values.toArray());
    }

    private PhysicalPlan parseSelect(List<String> tokens) {
        int[] pos = {1};
        List<String> projection = new ArrayList<>();
        List<Aggregate> aggregates = new ArrayList<>();
        if ("*".equals(tokens.get(pos[0]))) {
            pos[0]++;
        } else {
            do {
                if (isAggregateHead(tokens, pos[0])) {
                    aggregates.add(parseAggregate(tokens, pos));
                } else {
                    projection.add(requireIdent(tokens, pos[0]++));
                }
                if (pos[0] < tokens.size() && ",".equals(tokens.get(pos[0]))) {
                    pos[0]++;
                } else {
                    break;
                }
            } while (pos[0] < tokens.size());
        }
        requireKw(tokens, pos[0]++, "FROM");
        String tableName = requireIdent(tokens, pos[0]++);
        if (isJoinStart(tokens, pos[0])) {
            return parseJoin(tokens, pos, tableName, projection, aggregates);
        }
        Comparison where = parseOptionalWhere(tokens, pos);
        List<String> groupBy = List.of();
        if (pos[0] < tokens.size() && "GROUP".equalsIgnoreCase(tokens.get(pos[0]))) {
            pos[0]++;
            requireKw(tokens, pos[0]++, "BY");
            groupBy = parseColumnList(tokens, pos);
        }
        List<SortKey> sort = parseOptionalSort(tokens, pos);
        if (!aggregates.isEmpty() && !projection.isEmpty() && groupBy.isEmpty()) {
            throw new IllegalArgumentException("plain columns with aggregates require GROUP BY");
        }
        return new ScanPlan(new TableId(tableName), projection, where, sort, groupBy, aggregates);
    }

    private PhysicalPlan parseJoin(List<String> tokens, int[] pos, String leftTable,
                                   List<String> projection, List<Aggregate> aggregates) {
        if (!projection.isEmpty() || !aggregates.isEmpty()) {
            throw new UnsupportedOperationException("projection/aggregates in JOIN are not supported yet");
        }
        if ("INNER".equalsIgnoreCase(tokens.get(pos[0]))) pos[0]++;
        requireKw(tokens, pos[0]++, "JOIN");
        String rightTable = requireIdent(tokens, pos[0]++);
        requireKw(tokens, pos[0]++, "ON");
        String joinColumn = parseJoinColumn(tokens, pos);
        Comparison where = parseOptionalWhere(tokens, pos);
        List<SortKey> sort = parseOptionalSort(tokens, pos);
        if (pos[0] < tokens.size()) {
            throw new IllegalArgumentException("unexpected token after JOIN: " + tokens.get(pos[0]));
        }
        return new JoinPlan(new TableId(leftTable), new TableId(rightTable), joinColumn, where, sort);
    }

    private static boolean isJoinStart(List<String> tokens, int i) {
        if (i >= tokens.size()) return false;
        if ("JOIN".equalsIgnoreCase(tokens.get(i))) return true;
        return "INNER".equalsIgnoreCase(tokens.get(i))
                && i + 1 < tokens.size()
                && "JOIN".equalsIgnoreCase(tokens.get(i + 1));
    }

    private String parseJoinColumn(List<String> tokens, int[] pos) {
        String left = requireIdent(tokens, pos[0]++);
        if (pos[0] >= tokens.size() || !"=".equals(tokens.get(pos[0]))) {
            return unqualified(left);
        }
        pos[0]++;
        String right = requireIdent(tokens, pos[0]++);
        String leftName = unqualified(left);
        String rightName = unqualified(right);
        if (!leftName.equals(rightName)) {
            throw new UnsupportedOperationException(
                    "JOIN supports a single shared column, got: " + leftName + " = " + rightName);
        }
        return leftName;
    }

    private static String unqualified(String token) {
        int dot = token.lastIndexOf('.');
        if (dot < 0) return token;
        return token.substring(dot + 1);
    }

    private Comparison parseOptionalWhere(List<String> tokens, int[] pos) {
        if (pos[0] >= tokens.size() || !"WHERE".equalsIgnoreCase(tokens.get(pos[0]))) return null;
        pos[0]++;
        return parseComparison(tokens, pos);
    }

    private List<SortKey> parseOptionalSort(List<String> tokens, int[] pos) {
        if (pos[0] >= tokens.size() || !"ORDER".equalsIgnoreCase(tokens.get(pos[0]))) return List.of();
        pos[0]++;
        requireKw(tokens, pos[0]++, "BY");
        return parseSortKeys(tokens, pos);
    }

    private List<String> parseColumnList(List<String> tokens, int[] pos) {
        List<String> columns = new ArrayList<>();
        columns.add(requireIdent(tokens, pos[0]++));
        while (pos[0] < tokens.size() && ",".equals(tokens.get(pos[0]))) {
            pos[0]++;
            columns.add(requireIdent(tokens, pos[0]++));
        }
        return columns;
    }

    private boolean isAggregateHead(List<String> tokens, int i) {
        if (i + 1 >= tokens.size() || !"(".equals(tokens.get(i + 1))) return false;
        return switch (tokens.get(i).toUpperCase()) {
            case "COUNT", "SUM", "MIN", "MAX", "AVG" -> true;
            default -> false;
        };
    }

    private Aggregate parseAggregate(List<String> tokens, int[] pos) {
        AggregateFunction function = switch (tokens.get(pos[0]++).toUpperCase()) {
            case "COUNT" -> AggregateFunction.COUNT;
            case "SUM" -> AggregateFunction.SUM;
            case "MIN" -> AggregateFunction.MIN;
            case "MAX" -> AggregateFunction.MAX;
            case "AVG" -> AggregateFunction.AVG;
            default -> throw new IllegalArgumentException("unknown aggregate function");
        };
        require(tokens, pos[0]++, "(");
        String column;
        if ("*".equals(tokens.get(pos[0]))) {
            if (function != AggregateFunction.COUNT) {
                throw new IllegalArgumentException(function + "(*) is not supported");
            }
            column = null;
            pos[0]++;
        } else {
            column = requireIdent(tokens, pos[0]++);
        }
        require(tokens, pos[0]++, ")");
        String alias = null;
        if (pos[0] < tokens.size() && "AS".equalsIgnoreCase(tokens.get(pos[0]))) {
            pos[0]++;
            alias = requireIdent(tokens, pos[0]++);
        }
        return new Aggregate(function, column, alias);
    }

    private List<SortKey> parseSortKeys(List<String> tokens, int[] pos) {
        List<SortKey> sort = new ArrayList<>();
        sort.add(parseSortKey(tokens, pos));
        while (pos[0] < tokens.size() && ",".equals(tokens.get(pos[0]))) {
            pos[0]++;
            sort.add(parseSortKey(tokens, pos));
        }
        return sort;
    }

    private SortKey parseSortKey(List<String> tokens, int[] pos) {
        String column = requireIdent(tokens, pos[0]++);
        Direction direction = Direction.ASC;
        if (pos[0] < tokens.size()) {
            String next = tokens.get(pos[0]);
            if ("ASC".equalsIgnoreCase(next) || "DESC".equalsIgnoreCase(next)) {
                direction = "DESC".equalsIgnoreCase(next) ? Direction.DESC : Direction.ASC;
                pos[0]++;
            }
        }
        return new SortKey(column, direction);
    }

    private PhysicalPlan parseUpdate(List<String> tokens) {
        int[] pos = {1};
        String tableName = requireIdent(tokens, pos[0]++);
        requireKw(tokens, pos[0]++, "SET");

        List<Equality> assignments = new ArrayList<>();
        assignments.add(parseEquality(tokens, pos));
        while (pos[0] < tokens.size() && ",".equals(tokens.get(pos[0]))) {
            pos[0]++;
            assignments.add(parseEquality(tokens, pos));
        }
        requireKw(tokens, pos[0]++, "WHERE");
        Comparison where = parseComparison(tokens, pos);
        return new UpdatePlan(new TableId(tableName), assignments, where);
    }

    private PhysicalPlan parseDelete(List<String> tokens) {
        int[] pos = {1};
        requireKw(tokens, pos[0]++, "FROM");
        String tableName = requireIdent(tokens, pos[0]++);
        requireKw(tokens, pos[0]++, "WHERE");
        Comparison where = parseComparison(tokens, pos);
        return new DeletePlan(new TableId(tableName), where);
    }

    private Equality parseEquality(List<String> tokens, int[] pos) {
        String col = requireIdent(tokens, pos[0]++);
        require(tokens, pos[0]++, "=");
        Object value = parseLiteral(tokens.get(pos[0]++));
        return new Equality(col, value);
    }

    private Comparison parseComparison(List<String> tokens, int[] pos) {
        String col = requireIdent(tokens, pos[0]++);
        ComparisonOp op = parseComparisonOp(tokens.get(pos[0]++));
        Object value = parseLiteral(tokens.get(pos[0]++));
        return new Comparison(col, op, value);
    }

    private static ComparisonOp parseComparisonOp(String token) {
        return switch (token) {
            case "=" -> ComparisonOp.EQ;
            case ">" -> ComparisonOp.GT;
            case ">=" -> ComparisonOp.GE;
            case "<" -> ComparisonOp.LT;
            case "<=" -> ComparisonOp.LE;
            case "<>", "!=" -> ComparisonOp.NE;
            default -> throw new IllegalArgumentException("unknown comparison operator: " + token);
        };
    }

    private static Object parseLiteral(String tok) {
        if (tok.length() >= 2 && tok.charAt(0) == '\'' && tok.charAt(tok.length() - 1) == '\'') {
            return tok.substring(1, tok.length() - 1);
        }
        try {
            long l = Long.parseLong(tok);
            if (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) return (int) l;
            return l;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a literal: " + tok);
        }
    }

    private static ColumnType parseType(String name) {
        return switch (name.toUpperCase()) {
            case "INT" -> ColumnType.INT;
            case "LONG" -> ColumnType.LONG;
            case "STRING" -> ColumnType.STRING;
            default -> throw new IllegalArgumentException("unknown column type: " + name);
        };
    }

    private static String requireIdent(List<String> tokens, int i) {
        if (i >= tokens.size()) throw new IllegalArgumentException("unexpected end of sql");
        String tok = tokens.get(i);
        if ((tok.length() == 1 && "(),*=<>!".indexOf(tok.charAt(0)) >= 0)
                || ">=".equals(tok) || "<=".equals(tok) || "<>".equals(tok) || "!=".equals(tok)) {
            throw new IllegalArgumentException("expected identifier, got: " + tok);
        }
        return tok;
    }

    private static void require(List<String> tokens, int i, String expected) {
        if (i >= tokens.size() || !expected.equals(tokens.get(i))) {
            throw new IllegalArgumentException("expected '" + expected + "' at token " + i
                    + " (got: " + (i < tokens.size() ? tokens.get(i) : "<eof>") + ")");
        }
    }

    private static void requireKw(List<String> tokens, int i, String keyword) {
        if (i >= tokens.size() || !tokens.get(i).equalsIgnoreCase(keyword)) {
            throw new IllegalArgumentException("expected keyword '" + keyword + "' at token " + i
                    + " (got: " + (i < tokens.size() ? tokens.get(i) : "<eof>") + ")");
        }
    }

    // shortcut: токенайзер не поддерживает пробелы внутри 'строковых литералов'
    static List<String> tokenize(String sql) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                flush(cur, out);
            } else if (c == '(' || c == ')' || c == ',' || c == '=') {
                flush(cur, out);
                out.add(String.valueOf(c));
            } else if (c == '>' || c == '<' || c == '!') {
                flush(cur, out);
                char next = i + 1 < sql.length() ? sql.charAt(i + 1) : '\0';
                if (next == '=' || (c == '<' && next == '>')) {
                    out.add("" + c + next);
                    i++;
                } else {
                    out.add(String.valueOf(c));
                }
            } else {
                cur.append(c);
            }
        }
        flush(cur, out);
        return out;
    }

    private static void flush(StringBuilder cur, List<String> out) {
        if (cur.length() > 0) {
            out.add(cur.toString());
            cur.setLength(0);
        }
    }
}

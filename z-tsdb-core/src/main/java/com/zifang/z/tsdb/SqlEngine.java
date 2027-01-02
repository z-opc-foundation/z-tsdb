package com.zifang.z.tsdb;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * SQL 子集引擎（零依赖手写词法/递归下降语法分析 + 基于 Tsdb 索引的裁剪执行）。
 *
 * <pre>
 * SELECT * | 列[, ...] | 聚合函数(...) [AS 别名]
 * FROM measurement
 * [WHERE 条件]
 * [GROUP BY time(interval) [, tag...] | tag...]
 * [HAVING 聚合条件]
 * [ORDER BY 列 [ASC|DESC][, ...]]
 * [LIMIT n [OFFSET m]]
 * </pre>
 *
 * WHERE 支持 AND/OR/NOT、比较运算 (= != &lt;&gt; &lt; &lt;= &gt; &gt;= =~ !~)、IN、BETWEEN、
 * MATCH(field, '查询')，值可为数字、字符串、负号、时间字面量字符串（ISO-8601 或 yyyy-MM-dd）与 now() - 5m。
 */
final class SqlEngine {
    private SqlEngine() {
    }

    static SqlResult execute(Tsdb db, String sql) {
        long now = System.currentTimeMillis();
        SelectStmt stmt = new Parser(new Lexer(sql).tokens(), now).parseStatement();
        return stmt.execute(db, now);
    }

    // ------------------------------------------------------------------ lexer

    private enum TokenType {IDENT, STRING, NUMBER, DURATION, SYMBOL, EOF}

    private record Token(TokenType type, String text, Object value) {
    }

    private static final class Lexer {
        private final String s;
        private int pos;

        Lexer(String s) {
            this.s = s;
        }

        List<Token> tokens() {
            List<Token> out = new ArrayList<>();
            while (true) {
                skipWs();
                if (pos >= s.length()) {
                    out.add(new Token(TokenType.EOF, "<EOF>", null));
                    return out;
                }
                char c = s.charAt(pos);
                if (c == '\'') {
                    out.add(readString());
                } else if (c == '"') {
                    out.add(readQuotedIdent());
                } else if (Character.isLetter(c) || c == '_') {
                    out.add(readIdent());
                } else if (Character.isDigit(c)) {
                    out.add(readNumber());
                } else if (Character.isWhitespace(c)) {
                    pos++;
                } else {
                    out.add(readSymbol());
                }
            }
        }

        private void skipWs() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (Character.isWhitespace(c)) pos++;
                else if (c == '-' && pos + 1 < s.length() && s.charAt(pos + 1) == '-') {
                    while (pos < s.length() && s.charAt(pos) != '\n') pos++;
                } else break;
            }
        }

        private Token readString() {
            pos++;
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '\'') {
                    if (pos < s.length() && s.charAt(pos) == '\'') {
                        sb.append('\'');
                        pos++;
                    } else {
                        return new Token(TokenType.STRING, sb.toString(), sb.toString());
                    }
                } else if (c == '\\' && pos < s.length()) {
                    char e = s.charAt(pos++);
                    switch (e) {
                        case 'n' -> sb.append('\n');
                        case 't' -> sb.append('\t');
                        case 'r' -> sb.append('\r');
                        case '\'' -> sb.append('\'');
                        case '\\' -> sb.append('\\');
                        default -> sb.append(e);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new ZTsdbException("SQL 字符串字面量未闭合");
        }

        private Token readQuotedIdent() {
            pos++;
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') return new Token(TokenType.IDENT, sb.toString(), sb.toString());
                sb.append(c);
            }
            throw new ZTsdbException("SQL 引号标识符未闭合");
        }

        private Token readIdent() {
            int start = pos;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (Character.isLetterOrDigit(c) || c == '_') pos++;
                else break;
            }
            String text = s.substring(start, pos);
            return new Token(TokenType.IDENT, text, text);
        }

        private Token readNumber() {
            int start = pos;
            boolean floating = false;
            while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            if (pos < s.length() && s.charAt(pos) == '.') {
                floating = true;
                pos++;
                while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            }
            if (pos < s.length() && (s.charAt(pos) == 'e' || s.charAt(pos) == 'E')) {
                floating = true;
                pos++;
                if (pos < s.length() && (s.charAt(pos) == '+' || s.charAt(pos) == '-')) pos++;
                while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            }
            String numText = s.substring(start, pos);
            if (!floating && pos < s.length() && Character.isLetter(s.charAt(pos))) {
                int us = pos;
                while (pos < s.length() && Character.isLetter(s.charAt(pos))) pos++;
                String unit = s.substring(us, pos).toLowerCase(Locale.ROOT);
                long millis = unitMillis(unit);
                if (millis <= 0) throw new ZTsdbException("SQL 未知时间单位: " + unit);
                long value;
                try {
                    value = Math.multiplyExact(Long.parseLong(numText), millis);
                } catch (ArithmeticException | NumberFormatException e) {
                    throw new ZTsdbException("SQL 时间长度非法: " + numText + unit);
                }
                return new Token(TokenType.DURATION, numText + unit, value);
            }
            Object value = floating ? (Object) Double.parseDouble(numText) : parseLongOrDouble(numText);
            return new Token(TokenType.NUMBER, numText, value);
        }

        private Token readSymbol() {
            char c = s.charAt(pos);
            String two = pos + 1 < s.length() ? s.substring(pos, pos + 2) : "";
            if (two.equals("<=") || two.equals(">=") || two.equals("!=") || two.equals("<>")
                    || two.equals("=~") || two.equals("!~")) {
                pos += 2;
                return new Token(TokenType.SYMBOL, two, two);
            }
            pos++;
            return new Token(TokenType.SYMBOL, String.valueOf(c), String.valueOf(c));
        }
    }

    private static Object parseLongOrDouble(String text) {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            return Double.parseDouble(text);
        }
    }

    private static long unitMillis(String unit) {
        return switch (unit) {
            case "ms" -> 1L;
            case "s" -> 1000L;
            case "m" -> 60_000L;
            case "h" -> 3_600_000L;
            case "d" -> 86_400_000L;
            case "w" -> 604_800_000L;
            default -> -1L;
        };
    }

    // ------------------------------------------------------------------ AST

    private enum AggKind {
        COUNT, SUM, AVG, MIN, MAX, FIRST, LAST, RANGE, STDDEV, MEDIAN, QUANTILE, INCREASE, RATE, DERIVATIVE
    }

    private record AggCall(AggKind kind, String field, double quantile, String alias) {
        TsQuery.Agg toTsQueryAgg() {
            return switch (kind) {
                case COUNT -> TsQuery.Agg.COUNT;
                case SUM -> TsQuery.Agg.SUM;
                case AVG -> TsQuery.Agg.AVG;
                case MIN -> TsQuery.Agg.MIN;
                case MAX -> TsQuery.Agg.MAX;
                case FIRST -> TsQuery.Agg.FIRST;
                case LAST -> TsQuery.Agg.LAST;
                case RANGE -> TsQuery.Agg.RANGE;
                case STDDEV -> TsQuery.Agg.STDDEV;
                case MEDIAN -> TsQuery.Agg.MEDIAN;
                case QUANTILE -> TsQuery.Agg.QUANTILE;
                case INCREASE -> TsQuery.Agg.INCREASE;
                case RATE -> TsQuery.Agg.RATE;
                case DERIVATIVE -> TsQuery.Agg.DERIVATIVE;
            };
        }
    }

    private record SelectItem(String name, String alias, boolean star, AggCall agg) {
    }

    private record OrderItem(String column, boolean desc) {
    }

    private record OrderBy(List<OrderItem> items) {
    }

    private record GroupSpec(Long timeIntervalMillis, List<String> tags) {
    }

    private sealed interface Having permits HavingAnd, HavingOr, HavingNot, HavingCmp {
        boolean test(GroupAcc acc, Map<String, Object> rowByCol, List<AggCall> selectedAggs, long now);
    }

    private record HavingAnd(Having left, Having right) implements Having {
        @Override
        public boolean test(GroupAcc acc, Map<String, Object> rowByCol, List<AggCall> selectedAggs, long now) {
            return left.test(acc, rowByCol, selectedAggs, now) && right.test(acc, rowByCol, selectedAggs, now);
        }
    }

    private record HavingOr(Having left, Having right) implements Having {
        @Override
        public boolean test(GroupAcc acc, Map<String, Object> rowByCol, List<AggCall> selectedAggs, long now) {
            return left.test(acc, rowByCol, selectedAggs, now) || right.test(acc, rowByCol, selectedAggs, now);
        }
    }

    private record HavingNot(Having inner) implements Having {
        @Override
        public boolean test(GroupAcc acc, Map<String, Object> rowByCol, List<AggCall> selectedAggs, long now) {
            return !inner.test(acc, rowByCol, selectedAggs, now);
        }
    }

    private sealed interface HavingTerm permits AliasTerm, AggTerm {
    }

    private record AliasTerm(String name) implements HavingTerm {
    }

    private record AggTerm(AggCall call) implements HavingTerm {
    }

    private record HavingCmp(HavingTerm term, CmpOp op, ValueExpr right, Pattern pattern) implements Having {
        @Override
        public boolean test(GroupAcc acc, Map<String, Object> rowByCol, List<AggCall> selectedAggs, long now) {
            Object left;
            if (term instanceof AliasTerm at) {
                if (!rowByCol.containsKey(at.name())) throw new ZTsdbException("HAVING 未知列: " + at.name());
                left = rowByCol.get(at.name());
            } else if (term instanceof AggTerm ag) {
                AggCall c = ag.call();
                int idx = -1;
                for (int i = 0; i < selectedAggs.size(); i++) {
                    AggCall s = selectedAggs.get(i);
                    if (s.kind() == c.kind() && Objects.equals(s.field(), c.field())
                            && (c.kind() != AggKind.QUANTILE || Double.compare(s.quantile(), c.quantile()) == 0)) {
                        idx = i;
                        break;
                    }
                }
                if (idx < 0) throw new ZTsdbException("HAVING 中的聚合必须出现在 SELECT 列表中: " + c.kind()
                        + "(" + (c.field() == null ? "*" : c.field()) + ")");
                if (c.kind() == AggKind.COUNT) {
                    left = acc.counts[idx];
                } else {
                    List<Tsdb.Sample> samples = acc.samples.get(idx);
                    left = samples.isEmpty() ? null : Tsdb.aggregate(c.toTsQueryAgg(), c.quantile(), 0L, samples).value();
                }
            } else {
                throw new ZTsdbException("HAVING 条件非法");
            }
            Object rv = right.eval(now);
            return switch (op) {
                case REGEX -> left != null && pattern.matcher(String.valueOf(left)).matches();
                case NOT_REGEX -> left == null || !pattern.matcher(String.valueOf(left)).matches();
                case EQ -> left != null && CmpExpr.equalValues(left, rv);
                case NEQ -> left == null || !CmpExpr.equalValues(left, rv);
                default -> left != null && CmpExpr.compareOrdered(left, rv, op);
            };
        }
    }

    private sealed interface ValueExpr permits Literal, NowMinus {
        Object eval(long now);

        /** 常量折叠：仅当不依赖 now 的运行时变化（now 已在解析时固定）。 */
        default Object constant(long now) {
            return eval(now);
        }
    }

    private record Literal(Object value) implements ValueExpr {
        @Override
        public Object eval(long now) {
            return value;
        }
    }

    private record NowMinus(long millis) implements ValueExpr {
        @Override
        public Object eval(long now) {
            return now - millis;
        }
    }

    private enum CmpOp {EQ, NEQ, LT, LTE, GT, GTE, REGEX, NOT_REGEX}

    private sealed interface Expr permits AndExpr, OrExpr, NotExpr, CmpExpr, InExpr, MatchExpr, IsNullExpr {
        boolean test(EvalCtx ctx, RawPoint p);
    }

    private record EvalCtx(long now, MeasurementSchema schema) {
        Object resolve(String name, RawPoint p) {
            if (schema != null && schema.fieldType(name) != null) return p.field(name);
            return p.tags().get(name);
        }
    }

    private record AndExpr(Expr left, Expr right) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            return left.test(ctx, p) && right.test(ctx, p);
        }
    }

    private record OrExpr(Expr left, Expr right) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            return left.test(ctx, p) || right.test(ctx, p);
        }
    }

    private record NotExpr(Expr inner) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            return !inner.test(ctx, p);
        }
    }

    private record CmpExpr(String name, CmpOp op, ValueExpr right, Pattern pattern) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            Object left;
            if (name.equalsIgnoreCase("time")) left = p.timestamp();
            else left = ctx.resolve(name, p);
            Object rv = right.eval(ctx.now());
            switch (op) {
                case REGEX -> {
                    return left != null && pattern.matcher(String.valueOf(left)).matches();
                }
                case NOT_REGEX -> {
                    return left == null || !pattern.matcher(String.valueOf(left)).matches();
                }
                case EQ -> {
                    return left != null && equalValues(left, rv);
                }
                case NEQ -> {
                    return left == null || !equalValues(left, rv);
                }
                default -> {
                    if (left == null) return false;
                    return compareOrdered(left, rv, op);
                }
            }
        }

        private static boolean compareOrdered(Object left, Object right, CmpOp op) {
            int c;
            if (left instanceof Number && right instanceof Number) {
                c = Double.compare(((Number) left).doubleValue(), ((Number) right).doubleValue());
            } else if (left instanceof Number n && right instanceof String s) {
                Long r = tryParseTime(s);
                if (r == null) return false;
                c = Double.compare(n.doubleValue(), (double) r);
            } else if (left instanceof String ls && right instanceof String rs) {
                Long l = tryParseTime(ls);
                Long r = tryParseTime(rs);
                if (l != null && r != null) c = Long.compare(l, r);
                else c = ls.compareTo(rs);
            } else {
                return false;
            }
            return switch (op) {
                case LT -> c < 0;
                case LTE -> c <= 0;
                case GT -> c > 0;
                case GTE -> c >= 0;
                default -> false;
            };
        }

        private static boolean equalValues(Object left, Object right) {
            if (left instanceof Number && right == null) return false;
            if (left instanceof Number a && right instanceof Number b) {
                return Double.compare(a.doubleValue(), b.doubleValue()) == 0;
            }
            if (left instanceof Number a && right instanceof String s) {
                Long r = tryParseTime(s);
                return r != null && a.doubleValue() == (double) r;
            }
            if (left instanceof String a && right instanceof Number b) {
                Long l = tryParseTime(a);
                return l != null && (double) l == b.doubleValue();
            }
            return Objects.equals(left, right);
        }
    }

    private record InExpr(String name, List<ValueExpr> values) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            Object left = name.equalsIgnoreCase("time") ? (Object) p.timestamp() : ctx.resolve(name, p);
            if (left == null) return false;
            for (ValueExpr ve : values) {
                Object rv = ve.eval(ctx.now());
                if (rv == null) continue;
                if (left instanceof Number a && rv instanceof Number b) {
                    if (Double.compare(a.doubleValue(), b.doubleValue()) == 0) return true;
                } else if (Objects.equals(left, rv)) {
                    return true;
                }
            }
            return false;
        }
    }

    private record MatchExpr(String field, FullTextMatcher matcher) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            return matcher.matches(p);
        }
    }

    // ------------------------------------------------------------------ parser

    private record SelectStmt(List<SelectItem> items, String measurement, Expr where, GroupSpec group,
                              Having having, OrderBy order, int limit, int offset) {
        SqlResult execute(Tsdb db, long now) {
            MeasurementSchema schema = db.schemaForSql(measurement);
            boolean aggregate = items.stream().anyMatch(it -> it.agg() != null);
            if (aggregate) return executeAggregate(db, schema, now);
            if (having != null) throw new ZTsdbException("HAVING 仅用于聚合查询");
            return executeRaw(db, schema, now);
        }

        private Extraction extractWhere(Tsdb db, MeasurementSchema schema, long now) {
            long from = Long.MIN_VALUE;
            long to = Long.MAX_VALUE;
            List<TagMatcher> tagMatchers = new ArrayList<>();
            List<FullTextMatcher> textMatchers = new ArrayList<>();
            if (where != null) {
                List<Expr> conjuncts = new ArrayList<>();
                flattenAnd(where, conjuncts);
                for (Expr e : conjuncts) {
                    if (e instanceof CmpExpr c) {
                        if (c.name().equalsIgnoreCase("time")) {
                            Long v = toTimeMillis(c.right().eval(now));
                            if (v == null) continue;
                            switch (c.op()) {
                                case EQ -> {
                                    from = Math.max(from, v);
                                    to = Math.min(to, saturatedAdd(v, 1, Long.MAX_VALUE));
                                }
                                case GTE -> from = Math.max(from, v);
                                case GT -> from = Math.max(from, saturatedAdd(v, 1, Long.MAX_VALUE));
                                case LT -> to = Math.min(to, v);
                                case LTE -> to = Math.min(to, saturatedAdd(v, 1, Long.MAX_VALUE));
                                default -> {
                                }
                            }
                        } else if (schema == null || schema.fieldType(c.name()) == null) {
                            // 仅标签列：提取为 TagMatcher 做段级/分区裁剪，语义与残余谓词一致
                            Object rv = c.right().eval(now);
                            if (rv instanceof String str) {
                                switch (c.op()) {
                                    case EQ -> tagMatchers.add(TagMatcher.eq(c.name(), str));
                                    case NEQ -> tagMatchers.add(TagMatcher.neq(c.name(), str));
                                    case REGEX -> tagMatchers.add(TagMatcher.regex(c.name(), str));
                                    case NOT_REGEX -> tagMatchers.add(TagMatcher.notRegex(c.name(), str));
                                    default -> {
                                    }
                                }
                            }
                        }
                    } else if (e instanceof InExpr in && (schema == null || schema.fieldType(in.name()) == null)
                            && !in.name().equalsIgnoreCase("time")) {
                        List<String> values = new ArrayList<>();
                        boolean allStrings = true;
                        for (ValueExpr ve : in.values()) {
                            Object v = ve.eval(now);
                            if (v instanceof String s) values.add(s);
                            else {
                                allStrings = false;
                                break;
                            }
                        }
                        if (allStrings && !values.isEmpty()) tagMatchers.add(TagMatcher.in(in.name(), values));
                    } else if (e instanceof MatchExpr m) {
                        textMatchers.add(m.matcher());
                    }
                }
            }
            return new Extraction(from, to, tagMatchers, textMatchers);
        }

        private static void flattenAnd(Expr e, List<Expr> out) {
            if (e instanceof AndExpr a) {
                flattenAnd(a.left(), out);
                flattenAnd(a.right(), out);
            } else {
                out.add(e);
            }
        }

        private SqlResult executeRaw(Tsdb db, MeasurementSchema schema, long now) {
            Extraction ex = extractWhere(db, schema, now);
            EvalCtx ctx = new EvalCtx(now, schema);
            java.util.function.Predicate<RawPoint> predicate = where == null ? null : p -> where.test(ctx, p);
            Tsdb.Collected collected = db.collectForSql(measurement, ex.from, ex.to, ex.tagMatchers(), List.of(),
                    ex.textMatchers(), predicate);
            List<RawPoint> points = collected.points();
            List<String> tagKeys = new ArrayList<>(new TreeSet<>(db.tagKeys(measurement)));
            List<String> fieldNames = schema == null ? List.of() : new ArrayList<>(new TreeSet<>(schema.fields().keySet()));

            boolean hasStar = items.size() == 1 && items.get(0).star();
            List<String> columns = new ArrayList<>();
            columns.add("time");
            List<String> valueColumns = new ArrayList<>();
            if (hasStar) {
                valueColumns.addAll(tagKeys);
                valueColumns.addAll(fieldNames);
            } else {
                boolean measurementExists = schema != null || !tagKeys.isEmpty();
                for (SelectItem it : items) {
                    boolean knownTag = tagKeys.contains(it.name());
                    boolean knownField = schemaContains(schema, it.name());
                    if (measurementExists && !knownTag && !knownField) {
                        throw new ZTsdbException("未知列: " + it.name());
                    }
                    valueColumns.add(it.name());
                }
            }
            columns.addAll(hasStar ? valueColumns : items.stream().map(SelectItem::alias).toList());

            List<List<Object>> rows = new ArrayList<>(points.size());
            for (RawPoint p : points) {
                List<Object> row = new ArrayList<>(columns.size());
                row.add(p.timestamp());
                for (String col : valueColumns) {
                    Object v;
                    if (schemaContains(schema, col)) v = p.field(col);
                    else v = p.tags().get(col);
                    row.add(v);
                }
                rows.add(row);
            }
            OrderBy effectiveOrder = order;
            if (effectiveOrder != null && !hasStar) {
                List<OrderItem> mapped = new ArrayList<>(effectiveOrder.items().size());
                for (OrderItem oi : effectiveOrder.items()) {
                    OrderItem mo = oi;
                    if (!columns.contains(oi.column())) {
                        for (int i = 0; i < items.size(); i++) {
                            if (items.get(i).name().equals(oi.column())) {
                                mo = new OrderItem(columns.get(1 + i), oi.desc());
                                break;
                            }
                        }
                    }
                    mapped.add(mo);
                }
                effectiveOrder = new OrderBy(mapped);
            }
            sortRows(rows, columns, effectiveOrder, true);
            rows = sliceRows(rows, limit, offset);
            return new SqlResult(columns, rows, collected.scanned());
        }

        private SqlResult executeAggregate(Tsdb db, MeasurementSchema schema, long now) {
            Long timeInterval = group == null ? null : group.timeIntervalMillis();
            List<String> tagGroups = group == null ? List.of() : group.tags();
            boolean hasTimeGroup = timeInterval != null && timeInterval > 0;
            List<AggCall> aggs = new ArrayList<>();
            for (SelectItem it : items) {
                if (it.agg() != null) {
                    AggCall c = it.agg();
                    aggs.add(c);
                    if (schema != null) {
                        if (c.kind() == AggKind.COUNT && c.field() == null) continue;
                        FieldType ft = schema.fieldType(c.field());
                        if (ft == null) throw new ZTsdbException("字段不存在: " + measurement + "." + c.field());
                        if (c.kind() != AggKind.COUNT && ft != FieldType.DOUBLE && ft != FieldType.LONG) {
                            throw new ZTsdbException("聚合 " + c.kind() + " 需要数值字段: " + c.field());
                        }
                    }
                } else if (it.name().equalsIgnoreCase("time")) {
                    if (!hasTimeGroup) throw new ZTsdbException("聚合查询选择 time 需要 GROUP BY time(interval)");
                } else if (!tagGroups.contains(it.name())) {
                    throw new ZTsdbException("聚合查询中非聚合列必须出现在 GROUP BY 中: " + it.name());
                }
            }
            boolean selectedTime = items.stream().anyMatch(it -> it.agg() == null && it.name().equalsIgnoreCase("time"));
            List<String> columns = new ArrayList<>();
            if (hasTimeGroup && !selectedTime) columns.add("time");
            for (SelectItem it : items) columns.add(it.alias());

            if (schema == null) return new SqlResult(columns, List.of(), 0);

            Extraction ex = extractWhere(db, schema, now);
            EvalCtx ctx = new EvalCtx(now, schema);
            java.util.function.Predicate<RawPoint> predicate = where == null ? null : p -> where.test(ctx, p);
            Tsdb.Collected collected = db.collectForSql(measurement, ex.from, ex.to, ex.tagMatchers(), List.of(),
                    ex.textMatchers(), predicate);
            List<RawPoint> points = collected.points();

            Map<String, GroupAcc> groups = new TreeMap<>();
            for (RawPoint p : points) {
                List<String> tagVals = new ArrayList<>(tagGroups.size());
                StringBuilder keySb = new StringBuilder();
                for (String tag : tagGroups) {
                    String v = p.tags().getOrDefault(tag, "");
                    tagVals.add(v);
                    keySb.append(tag).append('\u0001').append(v).append('\u0002');
                }
                Long bucket = hasTimeGroup ? Math.floorDiv(p.timestamp(), timeInterval) * timeInterval : null;
                String fullKey = (bucket == null ? "*" : Long.toString(bucket)) + "|" + keySb;
                GroupAcc acc = groups.computeIfAbsent(fullKey, k -> new GroupAcc(bucket, tagVals, aggs.size()));
                for (int i = 0; i < aggs.size(); i++) {
                    AggCall c = aggs.get(i);
                    if (c.kind() == AggKind.COUNT) {
                        if (c.field() == null) acc.counts[i]++;
                        else if (p.field(c.field()) != null) acc.counts[i]++;
                    } else {
                        Object v = p.field(c.field());
                        if (v instanceof Number n) acc.samples.get(i).add(new Tsdb.Sample(p.timestamp(), n.doubleValue()));
                    }
                }
            }
            List<List<Object>> rows = new ArrayList<>(groups.size());
            for (GroupAcc acc : groups.values()) {
                List<Object> row = new ArrayList<>(columns.size());
                if (hasTimeGroup && !selectedTime) row.add(acc.bucket);
                int aggIndex = 0;
                for (SelectItem it : items) {
                    if (it.agg() == null) {
                        if (it.name().equalsIgnoreCase("time")) row.add(acc.bucket);
                        else row.add(acc.tagVals.get(tagGroups.indexOf(it.name())));
                        continue;
                    }
                    AggCall c = it.agg();
                    int i = aggIndex++;
                    if (c.kind() == AggKind.COUNT) {
                        row.add(acc.counts[i]);
                    } else {
                        List<Tsdb.Sample> samples = acc.samples.get(i);
                        if (samples.isEmpty()) {
                            row.add(null);
                        } else {
                            TsResult.Bucket b = Tsdb.aggregate(c.toTsQueryAgg(), c.quantile(), 0L, samples);
                            row.add(b.value());
                        }
                    }
                }
                if (having != null) {
                    Map<String, Object> rowByCol = new LinkedHashMap<>();
                    for (int i = 0; i < columns.size(); i++) rowByCol.put(columns.get(i), row.get(i));
                    if (!having.test(acc, rowByCol, aggs, now)) continue;
                }
                rows.add(row);
            }
            sortRows(rows, columns, order, false);
            rows = sliceRows(rows, limit, offset);
            return new SqlResult(columns, rows, collected.scanned());
        }

        private static boolean schemaContains(MeasurementSchema schema, String name) {
            return schema != null && schema.fieldType(name) != null;
        }

    }

    private record Extraction(long from, long to, List<TagMatcher> tagMatchers, List<FullTextMatcher> textMatchers) {
    }

    private static final class GroupAcc {
        final Long bucket;
        final List<String> tagVals;
        final long[] counts;
        final List<List<Tsdb.Sample>> samples;

        GroupAcc(Long bucket, List<String> tagVals, int aggCount) {
            this.bucket = bucket;
            this.tagVals = tagVals;
            this.counts = new long[aggCount];
            this.samples = new ArrayList<>(aggCount);
            for (int i = 0; i < aggCount; i++) this.samples.add(new ArrayList<>());
        }
    }

    private static List<List<Object>> sliceRows(List<List<Object>> rows, int limit, int offset) {
        int from = Math.min(offset, rows.size());
        int to = limit > 0 ? Math.min(rows.size(), from + limit) : rows.size();
        if (from == 0 && to == rows.size()) return rows;
        return new ArrayList<>(rows.subList(from, to));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void sortRows(List<List<Object>> rows, List<String> columns, OrderBy order, boolean defaultTimeAsc) {
        if (order != null) {
            List<Integer> cols = new ArrayList<>(order.items().size());
            List<Boolean> descs = new ArrayList<>(order.items().size());
            for (OrderItem oi : order.items()) {
                int idx = columns.indexOf(oi.column());
                if (idx < 0) idx = findColumnIndex(columns, oi.column());
                if (idx < 0) throw new ZTsdbException("ORDER BY 列不存在: " + oi.column());
                cols.add(idx);
                descs.add(oi.desc());
            }
            rows.sort((a, b) -> {
                for (int i = 0; i < cols.size(); i++) {
                    int c = compareCell(a.get(cols.get(i)), b.get(cols.get(i)));
                    if (c != 0) return descs.get(i) ? -c : c;
                }
                return 0;
            });
            return;
        }
        if (defaultTimeAsc && !rows.isEmpty() && columns.get(0).equals("time")) {
            rows.sort((a, b) -> compareCell(a.get(0), b.get(0)));
            return;
        }
        rows.sort((a, b) -> {
            for (int i = 0; i < Math.min(a.size(), b.size()); i++) {
                int c = compareCell(a.get(i), b.get(i));
                if (c != 0) return c;
            }
            return 0;
        });
    }

    private static int findColumnIndex(List<String> columns, String name) {
        return columns.indexOf(name);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareCell(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue());
        }
        if (a instanceof Comparable ca && a.getClass().isInstance(b)) {
            return ca.compareTo(b);
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    private static final class Parser {
        private final List<Token> tokens;
        private final long now;
        private int pos;

        Parser(List<Token> tokens, long now) {
            this.tokens = tokens;
            this.now = now;
        }

        Token peek() {
            return tokens.get(pos);
        }

        Token peek(int n) {
            int i = Math.min(tokens.size() - 1, pos + n);
            return tokens.get(i);
        }

        Token next() {
            return tokens.get(pos++);
        }

        boolean isKeyword(Token t, String kw) {
            return t.type() == TokenType.IDENT && t.text().equalsIgnoreCase(kw);
        }

        boolean matchKeyword(String kw) {
            if (isKeyword(peek(), kw)) {
                pos++;
                return true;
            }
            return false;
        }

        void expectKeyword(String kw) {
            if (!matchKeyword(kw)) throw new ZTsdbException("SQL 语法错误：期望 " + kw + "，实际 '" + peek().text() + "'");
        }

        boolean matchSymbol(String sym) {
            Token t = peek();
            if (t.type() == TokenType.SYMBOL && t.text().equals(sym)) {
                pos++;
                return true;
            }
            return false;
        }

        void expectSymbol(String sym) {
            if (!matchSymbol(sym)) throw new ZTsdbException("SQL 语法错误：期望 '" + sym + "'，实际 '" + peek().text() + "'");
        }

        String expectIdent() {
            Token t = peek();
            if (t.type() != TokenType.IDENT) throw new ZTsdbException("SQL 语法错误：期望标识符，实际 '" + t.text() + "'");
            pos++;
            return t.text();
        }

        SelectStmt parseStatement() {
            expectKeyword("SELECT");
            List<SelectItem> items = new ArrayList<>();
            do {
                items.add(parseSelectItem());
            } while (matchSymbol(","));
            expectKeyword("FROM");
            String measurement = expectIdent();
            Expr where = null;
            if (matchKeyword("WHERE")) where = parseOrExpr();
            GroupSpec group = null;
            if (matchKeyword("GROUP")) {
                expectKeyword("BY");
                List<String> tags = new ArrayList<>();
                Long timeInterval = null;
                do {
                    if (isKeyword(peek(), "time") && peek(1).type() == TokenType.SYMBOL && peek(1).text().equals("(")) {
                        pos += 2;
                        Token dur = peek();
                        if (dur.type() != TokenType.DURATION) throw new ZTsdbException("GROUP BY time(...) 需要时间间隔（如 1m）");
                        pos++;
                        expectSymbol(")");
                        if (timeInterval != null) throw new ZTsdbException("GROUP BY 只能出现一个 time(...)");
                        timeInterval = (Long) dur.value();
                    } else {
                        tags.add(expectIdent());
                    }
                } while (matchSymbol(","));
                group = new GroupSpec(timeInterval, tags);
            }
            Having having = null;
            if (matchKeyword("HAVING")) having = parseHaving();
            OrderBy order = null;
            if (matchKeyword("ORDER")) {
                expectKeyword("BY");
                List<OrderItem> orderItems = new ArrayList<>();
                do {
                    String col = expectIdent();
                    boolean desc = false;
                    if (matchKeyword("DESC")) desc = true;
                    else matchKeyword("ASC");
                    orderItems.add(new OrderItem(col, desc));
                } while (matchSymbol(","));
                order = new OrderBy(orderItems);
            }
            int limit = 0;
            int offset = 0;
            if (matchKeyword("LIMIT")) {
                Token t = peek();
                if (t.type() != TokenType.NUMBER || !(t.value() instanceof Long)) {
                    throw new ZTsdbException("LIMIT 需要整数");
                }
                pos++;
                limit = (int) Math.min(Integer.MAX_VALUE, (Long) t.value());
                if (limit < 0) throw new ZTsdbException("LIMIT 不能为负");
                if (matchKeyword("OFFSET")) {
                    Token o = peek();
                    if (o.type() != TokenType.NUMBER || !(o.value() instanceof Long) || (Long) o.value() < 0) {
                        throw new ZTsdbException("OFFSET 需要非负整数");
                    }
                    pos++;
                    offset = (int) Math.min(Integer.MAX_VALUE, (Long) o.value());
                }
            } else if (matchKeyword("OFFSET")) {
                Token o = peek();
                if (o.type() != TokenType.NUMBER || !(o.value() instanceof Long) || (Long) o.value() < 0) {
                    throw new ZTsdbException("OFFSET 需要非负整数");
                }
                pos++;
                offset = (int) Math.min(Integer.MAX_VALUE, (Long) o.value());
                if (matchKeyword("LIMIT")) {
                    Token t = peek();
                    if (t.type() != TokenType.NUMBER || !(t.value() instanceof Long) || (Long) t.value() < 0) {
                        throw new ZTsdbException("LIMIT 需要非负整数");
                    }
                    pos++;
                    limit = (int) Math.min(Integer.MAX_VALUE, (Long) t.value());
                }
            }
            while (matchSymbol(";")) {
                // 忽略末尾分号
            }
            if (peek().type() != TokenType.EOF) {
                throw new ZTsdbException("SQL 尾部存在多余内容: '" + peek().text() + "'");
            }
            return new SelectStmt(items, measurement, where, group, having, order, limit, offset);
        }

        private Having parseHaving() {
            Having left = parseHavingAnd();
            while (matchKeyword("OR")) left = new HavingOr(left, parseHavingAnd());
            return left;
        }

        private Having parseHavingAnd() {
            Having left = parseHavingNot();
            while (matchKeyword("AND")) left = new HavingAnd(left, parseHavingNot());
            return left;
        }

        private Having parseHavingNot() {
            if (matchKeyword("NOT")) return new HavingNot(parseHavingNot());
            return parseHavingPrimary();
        }

        private Having parseHavingPrimary() {
            if (matchSymbol("(")) {
                Having inner = parseHaving();
                expectSymbol(")");
                return inner;
            }
            Token t = peek();
            if (t.type() != TokenType.IDENT) throw new ZTsdbException("HAVING 语法错误：'" + t.text() + "'");
            HavingTerm term;
            if (peek(1).type() == TokenType.SYMBOL && peek(1).text().equals("(")) {
                term = new AggTerm(parseAggFunction());
            } else {
                pos++;
                term = new AliasTerm(t.text());
            }
            Token opTok = next();
            if (opTok.type() != TokenType.SYMBOL) {
                throw new ZTsdbException("HAVING 语法错误：期望比较运算符，实际 '" + opTok.text() + "'");
            }
            CmpOp op = switch (opTok.text()) {
                case "=" -> CmpOp.EQ;
                case "!=", "<>" -> CmpOp.NEQ;
                case "<" -> CmpOp.LT;
                case "<=" -> CmpOp.LTE;
                case ">" -> CmpOp.GT;
                case ">=" -> CmpOp.GTE;
                case "=~" -> CmpOp.REGEX;
                case "!~" -> CmpOp.NOT_REGEX;
                default -> throw new ZTsdbException("HAVING 未知比较运算符: " + opTok.text());
            };
            ValueExpr right = parseValueExpr();
            Pattern pattern = null;
            if (op == CmpOp.REGEX || op == CmpOp.NOT_REGEX) {
                Object rv = right.eval(now);
                if (!(rv instanceof String ps)) throw new ZTsdbException("正则匹配右侧需要字符串");
                try {
                    pattern = Pattern.compile(ps);
                } catch (Exception ex) {
                    throw new ZTsdbException("正则表达式非法: " + ps);
                }
            }
            return new HavingCmp(term, op, right, pattern);
        }

        private SelectItem parseSelectItem() {
            if (matchSymbol("*")) {
                return new SelectItem("*", "*", true, null);
            }
            Token t = peek();
            if (t.type() != TokenType.IDENT) throw new ZTsdbException("SELECT 列非法: '" + t.text() + "'");
            if (peek(1).type() == TokenType.SYMBOL && peek(1).text().equals("(")) {
                AggCall base = parseAggFunction();
                String alias = base.alias();
                if (matchKeyword("AS")) alias = expectIdent();
                return new SelectItem(alias, alias, false, new AggCall(base.kind(), base.field(), base.quantile(), alias));
            }
            String name = expectIdent();
            String alias = name;
            if (matchKeyword("AS")) alias = expectIdent();
            return new SelectItem(name, alias, false, null);
        }

        private AggCall parseAggFunction() {
            Token t = peek();
            if (t.type() != TokenType.IDENT) throw new ZTsdbException("聚合函数非法: '" + t.text() + "'");
            String fn = t.text().toLowerCase(Locale.ROOT);
            pos += 2; // name (
            AggKind kind = switch (fn) {
                case "count" -> AggKind.COUNT;
                case "sum" -> AggKind.SUM;
                case "avg" -> AggKind.AVG;
                case "min" -> AggKind.MIN;
                case "max" -> AggKind.MAX;
                case "first" -> AggKind.FIRST;
                case "last" -> AggKind.LAST;
                case "range" -> AggKind.RANGE;
                case "stddev" -> AggKind.STDDEV;
                case "median" -> AggKind.MEDIAN;
                case "quantile" -> AggKind.QUANTILE;
                case "increase" -> AggKind.INCREASE;
                case "rate" -> AggKind.RATE;
                case "derivative" -> AggKind.DERIVATIVE;
                default -> throw new ZTsdbException("未知聚合函数: " + t.text());
            };
            String field = null;
            double quantile = 0.5;
            if (kind == AggKind.COUNT && matchSymbol("*")) {
                field = null;
            } else {
                field = expectIdent();
            }
            if (kind == AggKind.QUANTILE) {
                expectSymbol(",");
                Token q = peek();
                if (q.type() != TokenType.NUMBER || !(q.value() instanceof Number)) {
                    throw new ZTsdbException("quantile 需要数字分位点");
                }
                pos++;
                quantile = ((Number) q.value()).doubleValue();
                if (quantile < 0 || quantile > 1) throw new ZTsdbException("quantile 分位点需在 [0,1]");
            }
            expectSymbol(")");
            String alias = kind.name().toLowerCase(Locale.ROOT) + "(" + (field == null ? "*" : field) + ")";
            return new AggCall(kind, field, quantile, alias);
        }

        Expr parseOrExpr() {
            Expr left = parseAndExpr();
            while (matchKeyword("OR")) {
                left = new OrExpr(left, parseAndExpr());
            }
            return left;
        }

        Expr parseAndExpr() {
            Expr left = parseNotExpr();
            while (matchKeyword("AND")) {
                left = new AndExpr(left, parseNotExpr());
            }
            return left;
        }

        Expr parseNotExpr() {
            if (matchKeyword("NOT")) return new NotExpr(parseNotExpr());
            return parsePrimaryExpr();
        }

        Expr parsePrimaryExpr() {
            if (matchSymbol("(")) {
                Expr inner = parseOrExpr();
                expectSymbol(")");
                return inner;
            }
            Token t = peek();
            if (t.type() != TokenType.IDENT) throw new ZTsdbException("WHERE 语法错误：'" + t.text() + "'");
            if (isKeyword(t, "MATCH") && peek(1).type() == TokenType.SYMBOL && peek(1).text().equals("(")) {
                pos += 2;
                String field = expectIdent();
                expectSymbol(",");
                Token q = peek();
                if (q.type() != TokenType.STRING) throw new ZTsdbException("MATCH 第二个参数需要字符串");
                pos++;
                expectSymbol(")");
                return new MatchExpr(field, FullTextMatcher.of(field, (String) q.value()));
            }
            String name = expectIdent();
            if (matchKeyword("IN")) {
                expectSymbol("(");
                List<ValueExpr> vals = new ArrayList<>();
                do {
                    vals.add(parseValueExpr());
                } while (matchSymbol(","));
                expectSymbol(")");
                if (vals.isEmpty()) throw new ZTsdbException("IN 列表不能为空");
                return new InExpr(name, vals);
            }
            if (matchKeyword("BETWEEN")) {
                ValueExpr lo = parseValueExpr();
                expectKeyword("AND");
                ValueExpr hi = parseValueExpr();
                return new AndExpr(new CmpExpr(name, CmpOp.GTE, lo, null), new CmpExpr(name, CmpOp.LTE, hi, null));
            }
            if (matchKeyword("IS")) {
                boolean not = matchKeyword("NOT");
                expectKeyword("NULL");
                // 不支持 NULL 字面量的完整三值逻辑，这里按字段/标签缺失判断
                return new IsNullExpr(name, not);
            }
            Token opTok = next();
            if (opTok.type() != TokenType.SYMBOL) {
                throw new ZTsdbException("WHERE 语法错误：期望比较运算符，实际 '" + opTok.text() + "'");
            }
            CmpOp op = switch (opTok.text()) {
                case "=" -> CmpOp.EQ;
                case "!=", "<>" -> CmpOp.NEQ;
                case "<" -> CmpOp.LT;
                case "<=" -> CmpOp.LTE;
                case ">" -> CmpOp.GT;
                case ">=" -> CmpOp.GTE;
                case "=~" -> CmpOp.REGEX;
                case "!~" -> CmpOp.NOT_REGEX;
                default -> throw new ZTsdbException("未知比较运算符: " + opTok.text());
            };
            ValueExpr right = parseValueExpr();
            Pattern pattern = null;
            if (op == CmpOp.REGEX || op == CmpOp.NOT_REGEX) {
                Object rv = right.eval(now);
                if (!(rv instanceof String s)) throw new ZTsdbException("正则匹配右侧需要字符串");
                try {
                    pattern = Pattern.compile(s);
                } catch (Exception e) {
                    throw new ZTsdbException("正则表达式非法: " + s);
                }
            }
            return new CmpExpr(name, op, right, pattern);
        }

        ValueExpr parseValueExpr() {
            boolean negative = matchSymbol("-");
            boolean positive = !negative && matchSymbol("+");
            Token t = peek();
            if (t.type() == TokenType.SYMBOL && t.text().equals("(")) {
                pos++;
                ValueExpr inner = parseValueExpr();
                expectSymbol(")");
                return negative ? negate(inner, now) : inner;
            }
            if (t.type() == TokenType.NUMBER) {
                pos++;
                Object v = t.value();
                if (negative) {
                    if (v instanceof Long l) return new Literal(-l);
                    return new Literal(-((Number) v).doubleValue());
                }
                return new Literal(v);
            }
            if (t.type() == TokenType.STRING) {
                pos++;
                if (negative || positive) throw new ZTsdbException("字符串不能带正负号");
                return new Literal(t.value());
            }
            if (t.type() == TokenType.DURATION) {
                pos++;
                long ms = (Long) t.value();
                if (negative) ms = -ms;
                return new Literal(ms);
            }
            if (t.type() == TokenType.IDENT) {
                if (isKeyword(t, "now") && peek(1).type() == TokenType.SYMBOL && peek(1).text().equals("(")) {
                    pos += 2;
                    expectSymbol(")");
                    long value = now;
                    while (true) {
                        if (matchSymbol("-")) {
                            Token d = peek();
                            if (d.type() != TokenType.DURATION) throw new ZTsdbException("now() 后需要时间间隔，如 - 5m");
                            pos++;
                            value -= (Long) d.value();
                        } else if (matchSymbol("+")) {
                            Token d = peek();
                            if (d.type() != TokenType.DURATION) throw new ZTsdbException("now() 后需要时间间隔，如 + 1s");
                            pos++;
                            value += (Long) d.value();
                        } else break;
                    }
                    return new Literal(value);
                }
                if (isKeyword(t, "true")) {
                    pos++;
                    return new Literal(Boolean.TRUE);
                }
                if (isKeyword(t, "false")) {
                    pos++;
                    return new Literal(Boolean.FALSE);
                }
                if (isKeyword(t, "null")) {
                    pos++;
                    return new Literal(null);
                }
            }
            throw new ZTsdbException("WHERE 值非法: '" + t.text() + "'");
        }

        private static ValueExpr negate(ValueExpr v, long now) {
            Object rv = v.eval(now);
            if (rv instanceof Long l) return new Literal(-l);
            if (rv instanceof Number n) return new Literal(-n.doubleValue());
            throw new ZTsdbException("无法取负");
        }
    }

    private record IsNullExpr(String name, boolean negated) implements Expr {
        @Override
        public boolean test(EvalCtx ctx, RawPoint p) {
            Object v = name.equalsIgnoreCase("time") ? (Object) p.timestamp() : ctx.resolve(name, p);
            return negated ? v != null : v == null;
        }
    }

    // ------------------------------------------------------------------ helpers

    private static Long toTimeMillis(Object v) {
        if (v instanceof Number n) return n.longValue();
        if (v instanceof String s) return tryParseTime(s);
        return null;
    }

    private static Long tryParseTime(String s) {
        if (s == null) return null;
        String t = s.trim();
        if (t.isEmpty()) return null;
        try {
            return Instant.parse(t).toEpochMilli();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return OffsetDateTime.parse(t).toInstant().toEpochMilli();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return LocalDateTime.parse(t).toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return LocalDate.parse(t).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (DateTimeParseException ignored) {
        }
        return null;
    }

    private static long saturatedAdd(long a, long b, long max) {
        try {
            return Math.min(max, Math.addExact(a, b));
        } catch (ArithmeticException e) {
            return max;
        }
    }
}

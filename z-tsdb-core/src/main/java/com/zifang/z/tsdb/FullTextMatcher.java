package com.zifang.z.tsdb;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * 字符串字段全文匹配器：对字段值做分词后，要求包含查询全部分词（AND 语义，大小写不敏感，中文按单字+bigram）。
 *
 * <p>查询执行时先利用段级 / 块级 token 倒排索引裁剪，再用本匹配器逐点精确判断。</p>
 */
public final class FullTextMatcher {
    private final String field;
    private final String query;
    private final Set<String> tokens;

    private FullTextMatcher(String field, String query) {
        if (field == null || field.isBlank()) throw new ZTsdbException("全文匹配字段不能为空");
        if (query == null || query.isBlank()) throw new ZTsdbException("全文查询词不能为空");
        Set<String> toks = TextTokenizer.tokenSet(query);
        if (toks.isEmpty()) throw new ZTsdbException("全文查询词没有可索引的词元: " + query);
        this.field = field;
        this.query = query;
        this.tokens = Collections.unmodifiableSet(new LinkedHashSet<>(toks));
    }

    public static FullTextMatcher of(String field, String query) {
        return new FullTextMatcher(field, query);
    }

    public String field() {
        return field;
    }

    public String query() {
        return query;
    }

    public Set<String> tokens() {
        return tokens;
    }

    public boolean matches(RawPoint point) {
        Object v = point.field(field);
        if (!(v instanceof String s)) return false;
        Set<String> doc = TextTokenizer.tokenSet(s);
        return doc.containsAll(tokens);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof FullTextMatcher that)) return false;
        return field.equals(that.field) && tokens.equals(that.tokens);
    }

    @Override
    public int hashCode() {
        return Objects.hash(field, tokens);
    }

    @Override
    public String toString() {
        return "MATCH(" + field + ", \"" + query + "\")";
    }
}

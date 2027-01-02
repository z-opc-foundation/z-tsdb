package com.zifang.z.tsdb;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 轻量文本分词（索引与查询共用）：
 * <ul>
 *   <li>连续 ASCII 字母/数字按小写整词；</li>
 *   <li>连续 CJK 字符拆成单字 + 相邻二元组（bigram），支持中文短语包含匹配；</li>
 *   <li>其他字符作为分隔符。</li>
 * </ul>
 */
final class TextTokenizer {
    private TextTokenizer() {
    }

    static Set<String> tokenSet(String text) {
        Set<String> out = new LinkedHashSet<>();
        if (text == null || text.isEmpty()) return out;
        StringBuilder word = new StringBuilder();
        int prevCjk = -1;
        int i = 0;
        while (i < text.length()) {
            int cp = text.codePointAt(i);
            i += Character.charCount(cp);
            if (isCjk(cp)) {
                flushWord(word, out);
                String ch = new String(Character.toChars(cp));
                out.add(ch);
                if (prevCjk >= 0) out.add(new String(Character.toChars(prevCjk)) + ch);
                prevCjk = cp;
            } else if (Character.isLetterOrDigit(cp)) {
                prevCjk = -1;
                word.appendCodePoint(Character.toLowerCase(cp));
            } else {
                flushWord(word, out);
                prevCjk = -1;
            }
        }
        flushWord(word, out);
        return out;
    }

    private static void flushWord(StringBuilder word, Set<String> out) {
        if (word.length() > 0) {
            out.add(word.toString());
            word.setLength(0);
        }
    }

    private static boolean isCjk(int cp) {
        Character.UnicodeScript script = Character.UnicodeScript.of(cp);
        return script == Character.UnicodeScript.HAN
                || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA
                || script == Character.UnicodeScript.HANGUL;
    }
}

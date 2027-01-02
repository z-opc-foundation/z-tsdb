package com.zifang.z.tsdb;

/**
 * 聚合查询空桶填充策略。非 {@link #NONE} 时必须指定 interval 且 from/to 为有限值。
 */
public enum Fill {
    /** 默认：不输出空桶。 */
    NONE,
    /** 空桶补 0。 */
    ZERO,
    /** 空桶沿用前一个有值的桶（前面没有值时为 null 桶）。 */
    PREVIOUS,
    /** 空桶在前后两个有值桶之间线性插值（两端缺值时为 null 桶）。 */
    LINEAR,
    /** 空桶输出 null 标记（{@link TsResult.Bucket#isNull()} 为 true，value 为 NaN）。 */
    NULL
}

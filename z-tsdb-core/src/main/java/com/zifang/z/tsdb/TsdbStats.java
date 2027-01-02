package com.zifang.z.tsdb;

/**
 * 数据库级统计快照。
 */
public record TsdbStats(
        long measurements,
        long series,
        long points,
        long memoryPoints,
        long diskPoints,
        long partitions,
        long segments,
        long segmentBytes,
        long walBytes,
        long minTimestamp,
        long maxTimestamp) {
}

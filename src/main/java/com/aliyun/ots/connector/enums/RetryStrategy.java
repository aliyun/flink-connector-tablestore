package com.aliyun.ots.connector.enums;

/**
 * Retry strategy for OTS operations
 */
public enum RetryStrategy {
    /**
     * Always retry strategy with count limit
     */
    COUNT,

    /**
     * Time-based retry strategy with timeout limit
     */
    TIME
}
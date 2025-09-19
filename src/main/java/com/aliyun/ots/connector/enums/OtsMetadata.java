package com.aliyun.ots.connector.enums;

/**
 * OTS metadata keys.
 */
public enum OtsMetadata {
    TYPE("type"),
    TIMESTAMP("timestamp"),
    EPOCH("epoch"),
    ROW_INDEX("row_index");

    private final String key;

    OtsMetadata(String key) {
        this.key = key;
    }

    public String getKey() {
        return key;
    }
}
package com.aliyun.ots.connector.enums;

/**
 * Overwrite mode used in OTS sink function
 */
public enum OverwriteMode {
    /**
     * Overwrite the entire row
     */
    PUT,

    /**
     * Update only specified columns
     */
    UPDATE
}
package com.aliyun.ots.connector.options;

import com.aliyun.ots.connector.enums.OverwriteMode;
import com.aliyun.ots.connector.enums.RetryStrategy;
import com.aliyun.ots.connector.enums.StorageType;

import org.apache.flink.configuration.ConfigOption;

import static org.apache.flink.configuration.ConfigOptions.key;

/**
 * Configuration options for OTS connector
 */
public class OtsOptions {

    // Required options
    public static final ConfigOption<String> INSTANCE_NAME =
            key("instanceName".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<String> TABLE_NAME =
            key("tableName".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<String> END_POINT =
            key("endPoint".toLowerCase()).stringType().noDefaultValue();

    // Authentication options
    public static final ConfigOption<String> OPTIONAL_ACCESSKEY_ID =
            key("accessId".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<String> OPTIONAL_ACCESSKEY_SECRET =
            key("accessKey".toLowerCase()).stringType().noDefaultValue();

    // Connection options
    public static final ConfigOption<Integer> OPTIONAL_IO_THREAD_COUNT =
            key("ioThreadCount".toLowerCase()).intType().defaultValue(4);
    public static final ConfigOption<Integer> OPTIONAL_CALLBACK_THREAD_POOL_SIZE =
            key("callbackThreadPoolSize".toLowerCase()).intType().defaultValue(4);
    public static final ConfigOption<Integer> OPTIONAL_CONNECT_TIMEOUT_MS =
            key("connectTimeout".toLowerCase()).intType().defaultValue(30000);
    public static final ConfigOption<Integer> OPTIONAL_SOCKET_TIMEOUT_MS =
            key("socketTimeout".toLowerCase()).intType().defaultValue(30000);
    public static final ConfigOption<Integer> OPTIONAL_MAX_RETRY_TIMES =
            key("maxRetryTimes".toLowerCase()).intType().defaultValue(10);
    public static final ConfigOption<Integer> OPTIONAL_RETRY_INTERVAL_MS =
            key("retryIntervalMs".toLowerCase()).intType().defaultValue(1000);

    // Source options
    public static final ConfigOption<String> OPTIONAL_TUNNEL_NAME =
            key("tunnelName".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<RetryStrategy> OPTIONAL_RETRY_STRATEGY =
            key("retryStrategy".toLowerCase())
                    .enumType(RetryStrategy.class)
                    .defaultValue(RetryStrategy.TIME);
    public static final ConfigOption<Integer> OPTIONAL_RETRY_COUNT =
            key("retryCount".toLowerCase()).intType().defaultValue(3);
    public static final ConfigOption<Integer> OPTIONAL_RETRY_TIMEOUT_MS =
            key("retryTimeoutMs".toLowerCase()).intType().defaultValue(180000);
    public static final ConfigOption<Integer> OPTIONAL_DATA_FETCH_TIMEOUT =
            key("dataFetchTimeoutMs".toLowerCase()).intType().defaultValue(10000);
    public static final ConfigOption<String> OPTIONAL_STREAM_ORIGIN_COLUMN_MAPPING =
            key("streamOriginColumnMapping".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<Boolean> OPTIONAL_OUTPUT_SPECIFIC_ROW_TYPE =
            key("outputSpecificRowType".toLowerCase()).booleanType().defaultValue(false);

    // Sink options
    public static final ConfigOption<String> OPTIONAL_VALUE_COLUMNS =
            key("valueColumns".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<Integer> OPTIONAL_BUFFER_SIZE =
            key("bufferSize".toLowerCase()).intType().defaultValue(5000);
    public static final ConfigOption<Long> OPTIONAL_BATCH_WRITE_TIMEOUT_MS =
            key("batchWriteTimeoutMs".toLowerCase()).longType().defaultValue(5000L);
    public static final ConfigOption<Integer> OPTIONAL_BATCH_SIZE =
            key("batchSize".toLowerCase()).intType().defaultValue(100);
    public static final ConfigOption<Integer> OPTIONAL_MAX_COLUMNS_COUNT =
            key("maxColumnsCount".toLowerCase()).intType().defaultValue(128);
    public static final ConfigOption<Boolean> OPTIONAL_IGNORE_DELETE =
            key("ignoreDelete".toLowerCase()).booleanType().defaultValue(false);
    public static final ConfigOption<Boolean> OPTIONAL_SKIP_INVALID =
            key("skipInvalidData".toLowerCase()).booleanType().defaultValue(false);
    public static final ConfigOption<OverwriteMode> OPTIONAL_OVERWRITE_MODE =
            key("overwriteMode".toLowerCase())
                    .enumType(OverwriteMode.class)
                    .defaultValue(OverwriteMode.PUT);
    public static final ConfigOption<String> OPTIONAL_AUTO_INCREMENT_KEY =
            key("autoIncrementKey".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<Long> OPTIONAL_DEFAULT_TIMESTAMP =
            key("defaultTimestampInMillisecond".toLowerCase()).longType().defaultValue(-1L);
    public static final ConfigOption<Boolean> OPTIONAL_DYNAMIC_COLUMN_SINK =
            key("dynamicColumnSink".toLowerCase()).booleanType().defaultValue(false);
    public static final ConfigOption<Boolean> OPTIONAL_CHECK_SINK_TABLE_META =
            key("checkSinkTableMeta".toLowerCase()).booleanType().defaultValue(true);
    public static final ConfigOption<Boolean> OPTIONAL_ENABLE_REQUEST_COMPRESSION =
            key("enableRequestCompression".toLowerCase()).booleanType().defaultValue(false);

    // Storage options
    public static final ConfigOption<StorageType> OPTIONAL_STORAGE_TYPE =
            key("storageType".toLowerCase())
                    .enumType(StorageType.class)
                    .defaultValue(StorageType.WIDE_COLUMN);
    public static final ConfigOption<String> OPTIONAL_TIMESERIES_SCHEMA =
            key("timeseriesSchema".toLowerCase()).stringType().noDefaultValue();
    public static final ConfigOption<Integer> OPTIONAL_BUCKET_COUNT =
            key("bucketCount".toLowerCase()).intType().defaultValue(4);
    public static final ConfigOption<Integer> OPTIONAL_BUCKET_CONCURRENCY =
            key("bucketConcurrency".toLowerCase()).intType().defaultValue(16);
}
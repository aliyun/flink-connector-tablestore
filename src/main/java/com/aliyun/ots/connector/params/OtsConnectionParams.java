package com.aliyun.ots.connector.params;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.aliyun.ots.connector.enums.OverwriteMode;
import com.aliyun.ots.connector.enums.RetryStrategy;
import com.aliyun.ots.connector.enums.StorageType;
import com.aliyun.ots.connector.options.OtsOptions;

import org.apache.flink.configuration.Configuration;

/**
 * Connection parameters for OTS connector
 */
public class OtsConnectionParams implements Serializable {

    private String instanceName;
    private String tableName;
    private String endPoint;
    private String accessId;
    private String accessKey;
    private String tunnelName;
    private Configuration properties;

    // Connection settings
    private int ioThreadCount;
    private int callbackThreadPoolSize;
    private int connectionTimeoutMs;
    private int socketTimeoutMs;
    private int retryTimes;
    private int retryIntervalMs;

    // Source settings
    private RetryStrategy retryStrategy;
    private int retryCount;
    private int retryTimeoutMs;
    private int dataFetchTimeoutMs;
    private Map<String, String> streamOriginColumnMap;
    private boolean outputSpecificRowType;

    // Sink settings
    private long batchWriteTimeoutMs;
    private int bufferSize;
    private int batchSize;
    private int maxColumnsCount;
    private boolean ignoreDelete;
    private boolean skipInvalidData;
    private String autoIncrementKey;
    private long timestamp;
    private boolean dynamicColumnSink;
    private boolean checkSinkTableMeta;
    private boolean enableRequestCompression;
    private OverwriteMode overwriteMode;
    private List<String> valueColumns;

    // Storage settings
    private StorageType storageType;
    private String timeseriesSchema;
    private int bucketCount;
    private int bucketConcurrency;

    public OtsConnectionParams() {}

    public OtsConnectionParams(Configuration configuration) {
        setInstanceName(configuration.getString(OtsOptions.INSTANCE_NAME));
        setTableName(configuration.getString(OtsOptions.TABLE_NAME));
        setEndPoint(configuration.getString(OtsOptions.END_POINT));
        setAccessId(configuration.getString(OtsOptions.OPTIONAL_ACCESSKEY_ID));
        setAccessKey(configuration.getString(OtsOptions.OPTIONAL_ACCESSKEY_SECRET));
        setTunnelName(configuration.getString(OtsOptions.OPTIONAL_TUNNEL_NAME));
        setStorageType(configuration.get(OtsOptions.OPTIONAL_STORAGE_TYPE));
        setIoThreadCount(configuration.getInteger(OtsOptions.OPTIONAL_IO_THREAD_COUNT));
        setCallbackThreadPoolSize(configuration.getInteger(OtsOptions.OPTIONAL_CALLBACK_THREAD_POOL_SIZE));
        setConnectionTimeoutMs(configuration.getInteger(OtsOptions.OPTIONAL_CONNECT_TIMEOUT_MS));
        setSocketTimeoutMs(configuration.getInteger(OtsOptions.OPTIONAL_SOCKET_TIMEOUT_MS));
        setRetryTimes(configuration.getInteger(OtsOptions.OPTIONAL_MAX_RETRY_TIMES));
        setBufferSize(configuration.getInteger(OtsOptions.OPTIONAL_BUFFER_SIZE));
        setBatchWriteTimeoutMs(configuration.getLong(OtsOptions.OPTIONAL_BATCH_WRITE_TIMEOUT_MS));
        setBatchSize(configuration.getInteger(OtsOptions.OPTIONAL_BATCH_SIZE));
        setMaxColumnsCount(configuration.getInteger(OtsOptions.OPTIONAL_MAX_COLUMNS_COUNT));
        setIgnoreDelete(configuration.getBoolean(OtsOptions.OPTIONAL_IGNORE_DELETE));
        setSkipInvalidData(configuration.getBoolean(OtsOptions.OPTIONAL_SKIP_INVALID));
        setValueColumns(configuration.getString(OtsOptions.OPTIONAL_VALUE_COLUMNS));
        setOverwriteMode(configuration.get(OtsOptions.OPTIONAL_OVERWRITE_MODE));
        setTimeseriesSchema(configuration.get(OtsOptions.OPTIONAL_TIMESERIES_SCHEMA));
        setRetryStrategy(configuration.get(OtsOptions.OPTIONAL_RETRY_STRATEGY));
        setRetryCount(configuration.getInteger(OtsOptions.OPTIONAL_RETRY_COUNT));
        setRetryIntervalMs(configuration.getInteger(OtsOptions.OPTIONAL_RETRY_INTERVAL_MS));
        setRetryTimeoutMs(configuration.getInteger(OtsOptions.OPTIONAL_RETRY_TIMEOUT_MS));
        setDataFetchTimeoutMs(configuration.getInteger(OtsOptions.OPTIONAL_DATA_FETCH_TIMEOUT));
        setAutoIncrementKey(configuration.getString(OtsOptions.OPTIONAL_AUTO_INCREMENT_KEY));
        setTimestamp(configuration.getLong(OtsOptions.OPTIONAL_DEFAULT_TIMESTAMP));
        setCheckSinkTableMeta(configuration.getBoolean(OtsOptions.OPTIONAL_CHECK_SINK_TABLE_META));
        setDynamicColumnSink(configuration.getBoolean(OtsOptions.OPTIONAL_DYNAMIC_COLUMN_SINK));
        setEnableRequestCompression(configuration.getBoolean(OtsOptions.OPTIONAL_ENABLE_REQUEST_COMPRESSION));
        setOutputSpecificRowType(configuration.getBoolean(OtsOptions.OPTIONAL_OUTPUT_SPECIFIC_ROW_TYPE));
        setStreamOriginColumnMap(convertStreamOriginColumnMappingToMap(
                configuration.getString(OtsOptions.OPTIONAL_STREAM_ORIGIN_COLUMN_MAPPING)));
        setBucketCount(configuration.getInteger(OtsOptions.OPTIONAL_BUCKET_COUNT));
        setBucketConcurrency(configuration.getInteger(OtsOptions.OPTIONAL_BUCKET_CONCURRENCY));
        this.properties = configuration;

        // Validation for dynamic column sink
        if (isDynamicColumnSink()) {
            if (getAutoIncrementKey() != null) {
                throw new IllegalArgumentException("Dynamic column mode does not support auto increment key.");
            }
            if (getOverwriteMode() != OverwriteMode.UPDATE) {
                throw new IllegalArgumentException("Dynamic column mode only supports UPDATE overwrite mode.");
            }
        }
    }

    public void check() {
        checkEmptyString(instanceName, "instance name must not empty!");
        checkEmptyString(tableName, "table name must not empty!");
        checkEmptyString(endPoint, "endPoint must not empty!");
    }

    private static void checkEmptyString(String target, String errorMsg) {
        if (target == null || target.trim().isEmpty()) {
            throw new IllegalArgumentException(errorMsg);
        }
    }

    private void checkPositiveValueConfig(int value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException("Config " + key + " must be positive, but got: " + value);
        }
    }

    private void checkPositiveValueConfig(long value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException("Config " + key + " must be positive, but got: " + value);
        }
    }

    /**
     * Convert stream origin column mapping string to map
     *
     * @param mapping example: origin_col1:col1,origin_col2:col2
     * @return mapping from origin column name to real column name
     */
    private Map<String, String> convertStreamOriginColumnMappingToMap(String mapping) {
        if (mapping == null || mapping.isEmpty()) {
            return new HashMap<>();
        }
        Map<String, String> res = new HashMap<>();
        int index = 0;
        while (index < mapping.length()) {
            int nextColonIndex = mapping.indexOf(":", index);
            int nextCommaIndex = mapping.indexOf(",", index);
            if (nextCommaIndex == -1) {
                nextCommaIndex = mapping.length();
            }
            if (nextColonIndex == -1 || nextColonIndex > nextCommaIndex) {
                throw new IllegalArgumentException("Invalid mapping format");
            }
            String key = mapping.substring(index, nextColonIndex).trim();
            String value = mapping.substring(nextColonIndex + 1, nextCommaIndex).trim();
            if (!key.isEmpty() && !value.isEmpty()) {
                res.put(key, value);
            } else {
                throw new IllegalArgumentException("Key or value in streamOriginColumnMapping cannot be empty");
            }
            index = nextCommaIndex + 1;
        }
        return res;
    }

    // Getters and Setters
    public String getInstanceName() {
        return instanceName;
    }

    public OtsConnectionParams setInstanceName(String instanceName) {
        this.instanceName = instanceName;
        return this;
    }

    public String getTableName() {
        return tableName;
    }

    public OtsConnectionParams setTableName(String tableName) {
        this.tableName = tableName;
        return this;
    }

    public String getEndPoint() {
        return endPoint;
    }

    public OtsConnectionParams setEndPoint(String endPoint) {
        this.endPoint = endPoint;
        return this;
    }

    public String getAccessId() {
        return accessId;
    }

    public OtsConnectionParams setAccessId(String accessId) {
        this.accessId = accessId;
        return this;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public OtsConnectionParams setAccessKey(String accessKey) {
        this.accessKey = accessKey;
        return this;
    }

    public String getTunnelName() {
        return tunnelName;
    }

    public void setTunnelName(String tunnelName) {
        this.tunnelName = tunnelName;
    }

    public Configuration getProperties() {
        return properties;
    }

    public OtsConnectionParams setProperties(Configuration properties) {
        this.properties = properties;
        return this;
    }

    public int getIoThreadCount() {
        return ioThreadCount;
    }

    public OtsConnectionParams setIoThreadCount(int ioThreadCount) {
        checkPositiveValueConfig(ioThreadCount, "ioThreadCount");
        this.ioThreadCount = ioThreadCount;
        return this;
    }

    public int getCallbackThreadPoolSize() {
        return callbackThreadPoolSize;
    }

    public OtsConnectionParams setCallbackThreadPoolSize(int callbackThreadPoolSize) {
        checkPositiveValueConfig(callbackThreadPoolSize, "callbackThreadPoolSize");
        this.callbackThreadPoolSize = callbackThreadPoolSize;
        return this;
    }

    public int getConnectionTimeoutMs() {
        return connectionTimeoutMs;
    }

    public OtsConnectionParams setConnectionTimeoutMs(int connectionTimeoutMs) {
        checkPositiveValueConfig(connectionTimeoutMs, "connectionTimeoutMs");
        this.connectionTimeoutMs = connectionTimeoutMs;
        return this;
    }

    public int getSocketTimeoutMs() {
        return socketTimeoutMs;
    }

    public OtsConnectionParams setSocketTimeoutMs(int socketTimeoutMs) {
        checkPositiveValueConfig(socketTimeoutMs, "socketTimeoutMs");
        this.socketTimeoutMs = socketTimeoutMs;
        return this;
    }

    public int getRetryTimes() {
        return retryTimes;
    }

    public OtsConnectionParams setRetryTimes(int retryTimes) {
        checkPositiveValueConfig(retryTimes, "retryTimes");
        this.retryTimes = retryTimes;
        return this;
    }

    public int getRetryIntervalMs() {
        return retryIntervalMs;
    }

    public OtsConnectionParams setRetryIntervalMs(int retryIntervalMs) {
        checkPositiveValueConfig(retryIntervalMs, "retryIntervalMs");
        this.retryIntervalMs = retryIntervalMs;
        return this;
    }

    public RetryStrategy getRetryStrategy() {
        return retryStrategy;
    }

    public OtsConnectionParams setRetryStrategy(RetryStrategy retryStrategy) {
        this.retryStrategy = retryStrategy;
        return this;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public OtsConnectionParams setRetryCount(int retryCount) {
        checkPositiveValueConfig(retryCount, "retryCount");
        this.retryCount = retryCount;
        return this;
    }

    public int getRetryTimeoutMs() {
        return retryTimeoutMs;
    }

    public OtsConnectionParams setRetryTimeoutMs(int retryTimeoutMs) {
        checkPositiveValueConfig(retryTimeoutMs, "retryTimeoutMs");
        this.retryTimeoutMs = retryTimeoutMs;
        return this;
    }

    public int getDataFetchTimeoutMs() {
        return dataFetchTimeoutMs;
    }

    public OtsConnectionParams setDataFetchTimeoutMs(int dataFetchTimeoutMs) {
        checkPositiveValueConfig(dataFetchTimeoutMs, "dataFetchTimeoutMs");
        this.dataFetchTimeoutMs = dataFetchTimeoutMs;
        return this;
    }

    public Map<String, String> getStreamOriginColumnMap() {
        if (streamOriginColumnMap == null) {
            return new HashMap<>();
        }
        return streamOriginColumnMap;
    }

    public void setStreamOriginColumnMap(Map<String, String> streamOriginColumnMap) {
        this.streamOriginColumnMap = streamOriginColumnMap;
    }

    public boolean isOutputSpecificRowType() {
        return outputSpecificRowType;
    }

    public void setOutputSpecificRowType(boolean outputSpecificRowType) {
        this.outputSpecificRowType = outputSpecificRowType;
    }

    public long getBatchWriteTimeoutMs() {
        return batchWriteTimeoutMs;
    }

    public OtsConnectionParams setBatchWriteTimeoutMs(long batchWriteTimeoutMs) {
        checkPositiveValueConfig(batchWriteTimeoutMs, "batchWriteTimeoutMs");
        this.batchWriteTimeoutMs = batchWriteTimeoutMs;
        return this;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    public OtsConnectionParams setBufferSize(int bufferSize) {
        checkPositiveValueConfig(bufferSize, "bufferSize");
        this.bufferSize = bufferSize;
        return this;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public OtsConnectionParams setBatchSize(int batchSize) {
        checkPositiveValueConfig(batchSize, "batchSize");
        this.batchSize = batchSize;
        return this;
    }

    public int getMaxColumnsCount() {
        return maxColumnsCount;
    }

    public OtsConnectionParams setMaxColumnsCount(int maxColumnsCount) {
        checkPositiveValueConfig(maxColumnsCount, "maxColumnsCount");
        this.maxColumnsCount = maxColumnsCount;
        return this;
    }

    public boolean isIgnoreDelete() {
        return ignoreDelete;
    }

    public OtsConnectionParams setIgnoreDelete(boolean ignoreDelete) {
        this.ignoreDelete = ignoreDelete;
        return this;
    }

    public boolean isSkipInvalidData() {
        return skipInvalidData;
    }

    public OtsConnectionParams setSkipInvalidData(boolean skipInvalidData) {
        this.skipInvalidData = skipInvalidData;
        return this;
    }

    public String getAutoIncrementKey() {
        return autoIncrementKey;
    }

    public OtsConnectionParams setAutoIncrementKey(String autoIncrementKey) {
        this.autoIncrementKey = autoIncrementKey;
        return this;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public boolean isDynamicColumnSink() {
        return dynamicColumnSink;
    }

    public void setDynamicColumnSink(boolean dynamicColumnSink) {
        this.dynamicColumnSink = dynamicColumnSink;
    }

    public boolean isCheckSinkTableMeta() {
        return checkSinkTableMeta;
    }

    public void setCheckSinkTableMeta(boolean checkSinkTableMeta) {
        this.checkSinkTableMeta = checkSinkTableMeta;
    }

    public boolean isEnableRequestCompression() {
        return enableRequestCompression;
    }

    public void setEnableRequestCompression(boolean enableRequestCompression) {
        this.enableRequestCompression = enableRequestCompression;
    }

    public OverwriteMode getOverwriteMode() {
        return overwriteMode;
    }

    public OtsConnectionParams setOverwriteMode(OverwriteMode overwriteMode) {
        this.overwriteMode = overwriteMode;
        return this;
    }

    public List<String> getValueColumnList() {
        return valueColumns;
    }

    public OtsConnectionParams setValueColumns(String columns) {
        if (columns != null) {
            valueColumns = Arrays.asList(columns.split("\\s*,\\s*"));
        } else {
            valueColumns = null;
        }
        return this;
    }

    public StorageType getStorageType() {
        return storageType;
    }

    public OtsConnectionParams setStorageType(StorageType storageType) {
        this.storageType = storageType;
        return this;
    }

    public String getTimeseriesSchema() {
        return timeseriesSchema;
    }

    public OtsConnectionParams setTimeseriesSchema(String timeseriesSchema) {
        this.timeseriesSchema = timeseriesSchema;
        return this;
    }

    public int getBucketCount() {
        return bucketCount;
    }

    public OtsConnectionParams setBucketCount(int bucketCount) {
        checkPositiveValueConfig(bucketCount, "bucketCount");
        this.bucketCount = bucketCount;
        return this;
    }

    public int getBucketConcurrency() {
        return bucketConcurrency;
    }

    public OtsConnectionParams setBucketConcurrency(int bucketConcurrency) {
        checkPositiveValueConfig(bucketConcurrency, "bucketConcurrency");
        this.bucketConcurrency = bucketConcurrency;
        return this;
    }
}
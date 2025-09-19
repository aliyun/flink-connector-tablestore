package com.aliyun.ots.connector.table;

import java.util.HashSet;
import java.util.Set;

import com.aliyun.ots.connector.options.OtsOptions;
import com.aliyun.ots.connector.params.OtsConnectionParams;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;

/**
 * Factory for creating OTS dynamic table source and sink
 */
public class OtsDynamicTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    public static final String IDENTIFIER = "ots";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(OtsOptions.INSTANCE_NAME);
        options.add(OtsOptions.TABLE_NAME);
        options.add(OtsOptions.END_POINT);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();

        // Authentication options
        options.add(OtsOptions.OPTIONAL_ACCESSKEY_ID);
        options.add(OtsOptions.OPTIONAL_ACCESSKEY_SECRET);

        // Connection options
        options.add(OtsOptions.OPTIONAL_IO_THREAD_COUNT);
        options.add(OtsOptions.OPTIONAL_CALLBACK_THREAD_POOL_SIZE);
        options.add(OtsOptions.OPTIONAL_CONNECT_TIMEOUT_MS);
        options.add(OtsOptions.OPTIONAL_SOCKET_TIMEOUT_MS);
        options.add(OtsOptions.OPTIONAL_MAX_RETRY_TIMES);
        options.add(OtsOptions.OPTIONAL_RETRY_INTERVAL_MS);

        // Source options
        options.add(OtsOptions.OPTIONAL_TUNNEL_NAME);
        options.add(OtsOptions.OPTIONAL_RETRY_STRATEGY);
        options.add(OtsOptions.OPTIONAL_RETRY_COUNT);
        options.add(OtsOptions.OPTIONAL_RETRY_TIMEOUT_MS);
        options.add(OtsOptions.OPTIONAL_DATA_FETCH_TIMEOUT);
        options.add(OtsOptions.OPTIONAL_STREAM_ORIGIN_COLUMN_MAPPING);
        options.add(OtsOptions.OPTIONAL_OUTPUT_SPECIFIC_ROW_TYPE);

        // Sink options
        options.add(OtsOptions.OPTIONAL_VALUE_COLUMNS);
        options.add(OtsOptions.OPTIONAL_BUFFER_SIZE);
        options.add(OtsOptions.OPTIONAL_BATCH_WRITE_TIMEOUT_MS);
        options.add(OtsOptions.OPTIONAL_BATCH_SIZE);
        options.add(OtsOptions.OPTIONAL_MAX_COLUMNS_COUNT);
        options.add(OtsOptions.OPTIONAL_IGNORE_DELETE);
        options.add(OtsOptions.OPTIONAL_SKIP_INVALID);
        options.add(OtsOptions.OPTIONAL_OVERWRITE_MODE);
        options.add(OtsOptions.OPTIONAL_AUTO_INCREMENT_KEY);
        options.add(OtsOptions.OPTIONAL_DEFAULT_TIMESTAMP);
        options.add(OtsOptions.OPTIONAL_DYNAMIC_COLUMN_SINK);
        options.add(OtsOptions.OPTIONAL_CHECK_SINK_TABLE_META);
        options.add(OtsOptions.OPTIONAL_ENABLE_REQUEST_COMPRESSION);

        // Storage options
        options.add(OtsOptions.OPTIONAL_STORAGE_TYPE);
        options.add(OtsOptions.OPTIONAL_TIMESERIES_SCHEMA);
        options.add(OtsOptions.OPTIONAL_BUCKET_COUNT);
        options.add(OtsOptions.OPTIONAL_BUCKET_CONCURRENCY);

        return options;
    }

    private void validate(Context context) {
        FactoryUtil.createTableFactoryHelper(this, context).validate();
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        validate(context);

        Configuration properties = new Configuration();
        context.getCatalogTable()
                .getOptions()
                .forEach((k, v) -> properties.setString(k.toLowerCase(), v));

        OtsConnectionParams connectionParams = new OtsConnectionParams(properties);

        return new OtsDynamicTableSource(context.getCatalogTable().getResolvedSchema(), connectionParams);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        validate(context);

        Configuration properties = new Configuration();
        context.getCatalogTable()
                .getOptions()
                .forEach((k, v) -> properties.setString(k.toLowerCase(), v));

        OtsConnectionParams connectionParams = new OtsConnectionParams(properties);

        return new OtsDynamicTableSink(context.getCatalogTable().getResolvedSchema(), connectionParams);
    }
}
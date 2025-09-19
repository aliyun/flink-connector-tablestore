package com.aliyun.ots.connector.sink;

import java.util.concurrent.atomic.AtomicReference;

import com.aliyun.ots.connector.params.OtsConnectionParams;

import com.alicloud.openservices.tablestore.ClientConfiguration;
import com.alicloud.openservices.tablestore.DefaultTableStoreWriter;
import com.alicloud.openservices.tablestore.TableStoreCallback;
import com.alicloud.openservices.tablestore.TableStoreWriter;
import com.alicloud.openservices.tablestore.core.auth.DefaultCredentials;
import com.alicloud.openservices.tablestore.model.DefaultRetryStrategy;
import com.alicloud.openservices.tablestore.model.RowChange;
import com.alicloud.openservices.tablestore.writer.RowWriteResult;
import com.alicloud.openservices.tablestore.writer.WriterConfig;
import com.alicloud.openservices.tablestore.writer.enums.DispatchMode;
import com.alicloud.openservices.tablestore.writer.enums.WriteMode;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * TableStore writer provider for managing TableStoreWriter instances
 */
public class TableStoreWriterProvider {
    private static final Logger LOG = LoggerFactory.getLogger(TableStoreWriterProvider.class);

    private final OtsConnectionParams connectionParams;
    // Track async write failures to propagate to main thread
    private final AtomicReference<Exception> asyncException = new AtomicReference<>();
    private TableStoreWriter client;
    private TableStoreCallback<RowChange, RowWriteResult> callback;

    public TableStoreWriterProvider(OtsConnectionParams connectionParams) {
        this.connectionParams = connectionParams;
    }

    public static TableStoreWriterProvider create(OtsConnectionParams param) {
        return new TableStoreWriterProvider(param);
    }

    public TableStoreWriter getClient() {
        if (client == null) {
            synchronized (this) {
                if (client == null) {
                    client = createClient();
                }
            }
        }
        return client;
    }

    private TableStoreWriter createClient() {
        // Configure client
        ClientConfiguration clientConfig = new ClientConfiguration();
        clientConfig.setIoThreadCount(connectionParams.getIoThreadCount());
        clientConfig.setConnectionTimeoutInMillisecond(connectionParams.getConnectionTimeoutMs());
        clientConfig.setSocketTimeoutInMillisecond(connectionParams.getSocketTimeoutMs());

        // Use default retry strategy
        clientConfig.setRetryStrategy(new DefaultRetryStrategy());

        // Configure writer
        WriterConfig writerConfig = new WriterConfig();
        writerConfig.setConcurrency(connectionParams.getBucketConcurrency());
        writerConfig.setBucketCount(connectionParams.getBucketCount());
        writerConfig.setMaxBatchRowsCount(connectionParams.getBatchSize());
        writerConfig.setMaxColumnsCount(connectionParams.getMaxColumnsCount());
        writerConfig.setDispatchMode(DispatchMode.HASH_PRIMARY_KEY);
        writerConfig.setWriteMode(WriteMode.SEQUENTIAL);

        // Create TableStore writer
        DefaultTableStoreWriter writer = new DefaultTableStoreWriter(
                connectionParams.getEndPoint(),
                new DefaultCredentials(connectionParams.getAccessId(), connectionParams.getAccessKey()),
                connectionParams.getInstanceName(),
                connectionParams.getTableName(),
                writerConfig,
                clientConfig,
                callback);

        return writer;
    }

    public void setWriterCallback(Counter outTps, Counter outBps, Counter outErrCounter) {
        this.callback = new TableStoreCallback<RowChange, RowWriteResult>() {

            @Override
            public void onCompleted(RowChange rowChange, RowWriteResult rowWriteResult) {
                if (outTps != null) {
                    outTps.inc();
                }
                if (outBps != null) {
                    outBps.inc(rowChange.getDataSize());
                }
                LOG.debug(
                        "Write rowChange succeed, primary key: "
                                + rowChange.getPrimaryKey());
            }

            @Override
            public void onFailed(RowChange rowChange, Exception e) {
                if (outErrCounter != null) {
                    outErrCounter.inc();
                }
                LOG.error(
                        "Failed to write rowChange, primary key: "
                                + rowChange.getPrimaryKey(),
                        e);

                // Store the exception for main thread to check
                asyncException.compareAndSet(null, e);
            }
        };

        if (this.client != null) {
            client.setResultCallback(callback);
        }
    }

    /**
     * Check if there's any async write failure and throw exception if found.
     * This should be called from the main thread to propagate async exceptions.
     */
    public void checkAsyncException() throws Exception {
        Exception exception = asyncException.getAndSet(null);
        if (exception != null) {
            throw new RuntimeException("Async write failed", exception);
        }
    }

    public void closeClient() {
        if (client != null) {
            try {
                client.close();
            } catch (Throwable e) {
                LOG.warn("Error when close ots writer", e);
            } finally {
                client = null;
            }
        }
    }

    public void close() {
        closeClient();
    }
}
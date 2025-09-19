package com.aliyun.ots.connector.sink;

import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import com.aliyun.ots.connector.params.OtsConnectionParams;

import com.alicloud.openservices.tablestore.ClientConfiguration;
import com.alicloud.openservices.tablestore.SyncClient;
import com.alicloud.openservices.tablestore.model.DefaultRetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * OTS client provider for managing SyncClient instances
 */
public class OtsClientProvider {

    private static final Logger LOG = LoggerFactory.getLogger(OtsClientProvider.class);

    private final OtsConnectionParams connectionParams;
    private SyncClient client;
    private ThreadPoolExecutor threadPoolExecutor;

    public OtsClientProvider(OtsConnectionParams connectionParams) {
        this.connectionParams = connectionParams;
    }

    public static OtsClientProvider create(OtsConnectionParams param) {
        return new OtsClientProvider(param);
    }

    public SyncClient getClient() {
        if (client == null) {
            synchronized (this) {
                if (client == null) {
                    client = createClient();
                }
            }
        }
        return client;
    }

    private SyncClient createClient() {
        // Configure OTS client
        ClientConfiguration clientConfig = new ClientConfiguration();
        clientConfig.setIoThreadCount(connectionParams.getIoThreadCount());
        clientConfig.setConnectionTimeoutInMillisecond(connectionParams.getConnectionTimeoutMs());
        clientConfig.setSocketTimeoutInMillisecond(connectionParams.getSocketTimeoutMs());

        // Use default retry strategy
        clientConfig.setRetryStrategy(new DefaultRetryStrategy());

        // Create thread pool for callback
        threadPoolExecutor = (ThreadPoolExecutor) Executors.newFixedThreadPool(
                connectionParams.getCallbackThreadPoolSize());

        // Create OTS client
        return new SyncClient(
                connectionParams.getEndPoint(),
                connectionParams.getAccessId(),
                connectionParams.getAccessKey(),
                connectionParams.getInstanceName(),
                clientConfig,
                null, // securityToken
                threadPoolExecutor
        );
    }

    public void shutdownAndSetNull() {
        if (client != null) {
            try {
                client.shutdown();
            } catch (Throwable e) {
                LOG.warn("Error when close ots client", e);
            } finally {
                client = null;
            }
        }

        if (threadPoolExecutor != null) {
            try {
                threadPoolExecutor.shutdown();
                if (!threadPoolExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                    threadPoolExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                threadPoolExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            } finally {
                threadPoolExecutor = null;
            }
        }
    }

    public void close() {
        shutdownAndSetNull();
    }
}
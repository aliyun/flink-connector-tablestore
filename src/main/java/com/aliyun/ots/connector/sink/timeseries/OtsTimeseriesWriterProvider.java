/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.aliyun.ots.connector.sink.timeseries;

import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.aliyun.ots.connector.params.OtsConnectionParams;

import com.alicloud.openservices.tablestore.ClientConfiguration;
import com.alicloud.openservices.tablestore.DefaultTableStoreTimeseriesWriter;
import com.alicloud.openservices.tablestore.TableStoreTimeseriesWriter;
import com.alicloud.openservices.tablestore.core.auth.DefaultCredentials;
import com.alicloud.openservices.tablestore.model.DefaultRetryStrategy;
import com.alicloud.openservices.tablestore.model.timeseries.TimeseriesTableRow;
import com.alicloud.openservices.tablestore.timeserieswriter.TimeseriesWriterResult;
import com.alicloud.openservices.tablestore.timeserieswriter.config.TimeseriesWriterConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * OTS Timeseries Writer Provider.
 */
public class OtsTimeseriesWriterProvider {
    private static final Logger LOG = LoggerFactory.getLogger(OtsTimeseriesWriterProvider.class);

    private final String instanceName;
    private final String endPoint;
    private final String accessId;
    private final String accessKey;
    private final ClientConfiguration clientConfig;
    private final TimeseriesWriterConfig writerConfig;
    private TableStoreTimeseriesWriter client;

    public OtsTimeseriesWriterProvider(
            String instanceName,
            String endPoint,
            String accessId,
            String accessKey,
            ClientConfiguration clientConfig,
            TimeseriesWriterConfig writerConfig) {
        this.instanceName = instanceName;
        this.endPoint = endPoint;
        this.accessId = accessId;
        this.accessKey = accessKey;
        this.clientConfig = clientConfig;
        this.writerConfig = writerConfig;
    }

    public static OtsTimeseriesWriterProvider create(OtsConnectionParams param) {
        ClientConfiguration clientConfig = new ClientConfiguration();
        clientConfig.setIoThreadCount(param.getIoThreadCount());
        clientConfig.setConnectionTimeoutInMillisecond(param.getConnectionTimeoutMs());
        clientConfig.setSocketTimeoutInMillisecond(param.getSocketTimeoutMs());

        com.aliyun.ots.connector.enums.RetryStrategy retryStrategy = param.getRetryStrategy();
        if (retryStrategy == com.aliyun.ots.connector.enums.RetryStrategy.COUNT) {
            Integer retryCount = param.getRetryCount();
            int retryIntervalMs = param.getRetryIntervalMs();
            clientConfig.setRetryStrategy(new SinkAlwaysRetryStrategy(retryCount, retryIntervalMs));
        } else {
            Integer retryTimeoutS = param.getRetryTimeoutMs();
            clientConfig.setRetryStrategy(
                    new DefaultRetryStrategy(retryTimeoutS, TimeUnit.MILLISECONDS));
        }

        TimeseriesWriterConfig writerConfig = new TimeseriesWriterConfig();
        writerConfig.setConcurrency(param.getBucketConcurrency());
        writerConfig.setBucketCount(param.getBucketCount());
        writerConfig.setMaxBatchRowsCount(param.getBatchSize());
        // Fix: setFlushInterval expects int, not long
        writerConfig.setFlushInterval((int) param.getBatchWriteTimeoutMs());

        return new OtsTimeseriesWriterProvider(
                param.getInstanceName(),
                param.getEndPoint(),
                param.getAccessId(),
                param.getAccessKey(),
                clientConfig,
                writerConfig);
    }

    public synchronized TableStoreTimeseriesWriter getClient() {
        if (client == null) {
            // Use the correct constructor: endpoint, credentials, instanceName, config, callback
            client = new DefaultTableStoreTimeseriesWriter(
                    endPoint,
                    new DefaultCredentials(accessId, accessKey),
                    instanceName,
                    writerConfig,
                    null); // callback can be null
        }
        return client;
    }

    public TableStoreTimeseriesWriter getClient(boolean forceRefresh, boolean refreshCredentials) {
        if (forceRefresh) {
            shutdownAndSetNull();
        }
        return getClient();
    }

    public void shutdownAndSetNull() {
        if (client != null) {
            try {
                client.close();
            } catch (Throwable e) {
                LOG.warn("Error when close ots timeseries writer", e);
            } finally {
                client = null;
            }
        }
    }

    public void setClientNull() {
        client = null;
    }

    // Wrapper methods for TableStoreTimeseriesWriter interface
    public Future<TimeseriesWriterResult> addTimeseriesRowChangeWithFuture(TimeseriesTableRow row) {
        return getClient().addTimeseriesRowChangeWithFuture(row);
    }

    public Future<TimeseriesWriterResult> addTimeseriesRowChangeWithFuture(List<TimeseriesTableRow> rows) {
        return getClient().addTimeseriesRowChangeWithFuture(rows);
    }

    public void flush() {
        getClient().flush();
    }
}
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

package com.aliyun.ots.connector.source.tunnel;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.aliyun.ots.connector.params.OtsConnectionParams;

import com.alicloud.openservices.tablestore.ClientConfiguration;
import com.alicloud.openservices.tablestore.TunnelClient;
import com.alicloud.openservices.tablestore.TunnelClientInterface;
import com.alicloud.openservices.tablestore.model.AlwaysRetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * OTS Tunnel Client Provider.
 */
public class OtsTunnelClientProvider {
    private static final Logger logger = LoggerFactory.getLogger(OtsTunnelClientProvider.class);
    private final OtsConnectionParams param;
    private final ClientConfiguration clientConfig;
    private TunnelClient client;

    public OtsTunnelClientProvider(OtsConnectionParams param) {
        this.param = param;
        clientConfig = new ClientConfiguration();
        clientConfig.setIoThreadCount(param.getIoThreadCount());
        clientConfig.setEnableRequestCompression(param.isEnableRequestCompression());
        com.aliyun.ots.connector.enums.RetryStrategy retryStrategy = param.getRetryStrategy();
        if (retryStrategy == com.aliyun.ots.connector.enums.RetryStrategy.COUNT) {
            int retryCount = param.getRetryCount();
            int retryIntervalMs = param.getRetryIntervalMs();
            clientConfig.setRetryStrategy(new AlwaysRetryStrategy(retryCount, retryIntervalMs));
        } else {
            int retryTimeoutS = param.getRetryTimeoutMs();
            clientConfig.setRetryStrategy(
                    new com.aliyun.ots.connector.source.tunnel.TunnelRetryStrategy(retryTimeoutS, TimeUnit.MILLISECONDS));
        }
    }

    public synchronized TunnelClientInterface getClient() {
        if (client == null) {
            client = new TunnelClient(
                    param.getEndPoint(),
                    param.getAccessId(),
                    param.getAccessKey(),
                    param.getInstanceName(),
                    clientConfig,
                    null,
                    Executors.newFixedThreadPool(param.getCallbackThreadPoolSize()));
        }
        return client;
    }

    public void shutdownAndSetNull() {
        if (client != null) {
            try {
                client.shutdown();
            } catch (Throwable e) {
                logger.warn("Error when close ots tunnel client", e);
            } finally {
                client = null;
            }
        }
    }

    public void setClientNull() {
        client = null;
    }
}
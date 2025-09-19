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

package com.aliyun.ots.connector.source.enumerator;

import java.util.Queue;
import java.util.Set;

import com.aliyun.ots.connector.source.split.OtsInputSplit;

/**
 * {@link OtsSourceEnumState}.
 */
public class OtsSourceEnumState {

    private final Queue<OtsInputSplit> pendingSplits;

    private final Queue<String> pendingChannels;

    private final Set<String> allChannels;

    public OtsSourceEnumState(
            Queue<OtsInputSplit> pendingSplits,
            Queue<String> pendingChannels,
            Set<String> allChannels) {
        this.pendingSplits = pendingSplits;
        this.pendingChannels = pendingChannels;
        this.allChannels = allChannels;
    }

    public Queue<OtsInputSplit> getPendingSplits() {
        return pendingSplits;
    }

    public Queue<String> getPendingChannels() {
        return pendingChannels;
    }

    public Set<String> getAllChannels() {
        return allChannels;
    }
}
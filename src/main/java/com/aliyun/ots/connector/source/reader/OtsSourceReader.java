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

package com.aliyun.ots.connector.source.reader;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Supplier;

import com.aliyun.ots.connector.source.split.OtsInputSplit;
import com.aliyun.ots.connector.source.split.OtsInputSplitState;
import com.aliyun.ots.connector.source.tunnel.OtsTunnelApi;

import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link SingleThreadMultiplexSourceReaderBase} implementation that manages readers to read
 * records from ots shard.
 */
public class OtsSourceReader<T>
        extends SingleThreadMultiplexSourceReaderBase<
        Tuple3<T, Long, Long>, T, OtsInputSplit, OtsInputSplitState> {

    private static final Logger LOG = LoggerFactory.getLogger(OtsSourceReader.class);
    private final OtsTunnelApi tunnelApi;
    private final Queue<String> pendingToFinishedSplits = new ConcurrentLinkedQueue<>();
    private final Map<Long, Set<String>> checkpointFinishedSplits = new ConcurrentHashMap<>();

    // Track checkpoint states for all splits (both active and finished)
    private final Map<Long, Map<String, String>> checkpointSplitStates = new ConcurrentHashMap<>();

    public OtsSourceReader(
            OtsTunnelApi tunnelApi,
            FutureCompletingBlockingQueue<RecordsWithSplitIds<Tuple3<T, Long, Long>>> elementsQueue,
            Supplier<SplitReader<Tuple3<T, Long, Long>, OtsInputSplit>> splitReaderSupplier,
            RecordEmitter<Tuple3<T, Long, Long>, T, OtsInputSplitState> recordEmitter,
            Configuration config,
            SourceReaderContext context) {
        super(elementsQueue, splitReaderSupplier, recordEmitter, config, context);
        this.tunnelApi = tunnelApi;
    }

    @Override
    public void start() {
        LOG.info("ots source reader init: {}", context.getIndexOfSubtask());
    }

    @Override
    protected void onSplitFinished(Map<String, OtsInputSplitState> finishedSplitIds) {
        finishedSplitIds.forEach(
                (ignored, splitState) -> {
                    pendingToFinishedSplits.add(splitState.splitId());
                });
    }

    @Override
    protected OtsInputSplitState initializedState(OtsInputSplit otsInputSplit) {
        return new OtsInputSplitState(otsInputSplit);
    }

    @Override
    protected OtsInputSplit toSplitType(String s, OtsInputSplitState otsInputSplitState) {
        return otsInputSplitState.toOtsInputSplit();
    }

    @Override
    public List<OtsInputSplit> snapshotState(long checkpointId) {
        LOG.info("snapshotState, checkpoint id: {}", checkpointId);

        // Collect finished splits
        Set<String> finishedSplits = new HashSet<>();
        while (!pendingToFinishedSplits.isEmpty()) {
            finishedSplits.add(pendingToFinishedSplits.poll());
        }
        LOG.info("snapshotState, finishedSplits: {}", finishedSplits);
        checkpointFinishedSplits.put(checkpointId, finishedSplits);

        // Get current split states - use the parent class method to get current splits
        List<OtsInputSplit> currentSplits = super.snapshotState(checkpointId);
        Map<String, String> currentSplitStates = new HashMap<>();

        // Collect current token states from the splits returned by parent
        if (currentSplits != null) {
            for (OtsInputSplit split : currentSplits) {
                currentSplitStates.put(split.splitId(), split.getToken());
                LOG.debug("snapshotState, active split: {} with token: {}", split.splitId(), split.getToken());
            }
        }

        // Store checkpoint states for later use in notifyCheckpointComplete
        checkpointSplitStates.put(checkpointId, currentSplitStates);
        LOG.info("snapshotState, saved {} split states for checkpoint {}", currentSplitStates.size(), checkpointId);

        return currentSplits;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        LOG.info("notifyCheckpointComplete, checkpoint id: {}", checkpointId);

        // Handle finished splits checkpoint
        if (checkpointFinishedSplits.containsKey(checkpointId)) {
            checkpointFinishedSplits
                    .get(checkpointId)
                    .forEach(
                            finishedSplit -> {
                                reportFinishedToOts(finishedSplit);
                            });
            checkpointFinishedSplits.remove(checkpointId);
        }

        // Handle active splits checkpoint - report current consumption positions to OTS
        if (checkpointSplitStates.containsKey(checkpointId)) {
            Map<String, String> splitStates = checkpointSplitStates.get(checkpointId);
            for (Map.Entry<String, String> entry : splitStates.entrySet()) {
                String splitId = entry.getKey();
                String token = entry.getValue();
                try {
                    LOG.debug("Checkpointing split {} with token {} at checkpoint {}", splitId, token, checkpointId);
                    tunnelApi.checkpoint(splitId, token);
                } catch (Exception e) {
                    LOG.error("Failed to checkpoint split {} with token {} at checkpoint {}", splitId, token, checkpointId, e);
                    throw new RuntimeException("Failed to checkpoint split " + splitId, e);
                }
            }
            checkpointSplitStates.remove(checkpointId);
            LOG.info("notifyCheckpointComplete, checkpointed {} splits for checkpoint {}", splitStates.size(), checkpointId);
        }

        super.notifyCheckpointComplete(checkpointId);
    }

    private void reportFinishedToOts(String splitId) {
        LOG.info("reportFinishedToOts, split id: {}", splitId);
        try {
            this.tunnelApi.checkpoint(splitId, OtsSplitReader.OTS_FINISHED);
        } catch (Exception e) {
            LOG.error(
                    String.format(
                            "Fatal error: Read Records or Update Finished CheckPoint Failed %s",
                            e));
            throw new RuntimeException("Fatal error: Update finished CheckPoint failed ", e);
        }
    }
}
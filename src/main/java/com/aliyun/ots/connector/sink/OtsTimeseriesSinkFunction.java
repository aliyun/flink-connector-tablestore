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

package com.aliyun.ots.connector.sink;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import com.aliyun.ots.connector.params.OtsConnectionParams;
import com.aliyun.ots.connector.sink.timeseries.OtsTimeseriesSinkSchema;
import com.aliyun.ots.connector.sink.timeseries.OtsTimeseriesWriterProvider;
import com.aliyun.ots.connector.sink.timeseries.TimeseriesRowColIndex;
import com.aliyun.ots.connector.util.OtsRowUtils;

import com.alicloud.openservices.tablestore.TableStoreException;
import com.alicloud.openservices.tablestore.core.ErrorCode;
import com.alicloud.openservices.tablestore.model.ColumnValue;
import com.alicloud.openservices.tablestore.model.timeseries.TimeseriesKey;
import com.alicloud.openservices.tablestore.model.timeseries.TimeseriesRow;
import com.alicloud.openservices.tablestore.model.timeseries.TimeseriesTableRow;
import com.alicloud.openservices.tablestore.timeserieswriter.TimeseriesWriterResult;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ots {@link OtsTimeseriesSinkFunction} implementation that put sink data to OTS timeseries table.
 */
public class OtsTimeseriesSinkFunction extends RichSinkFunction<RowData>
        implements CheckpointedFunction {

    private static final long serialVersionUID = 2L;
    private static final Logger LOG = LoggerFactory.getLogger(OtsTimeseriesSinkFunction.class);
    private static final String DUPLICATE_RATIO = "dup_ratio";
    private int defaultBatchSize;
    private int defaultFlushSize;
    private long defaultFlushWriteTimeoutMs;
    private final RowType rowType;
    private final OtsConnectionParams param;
    private final OtsTimeseriesSinkSchema timeseriesSchema;
    private transient List<Future<TimeseriesWriterResult>> futureBuffer;
    private transient OtsTimeseriesWriterProvider writerProvider = null;
    private transient Counter outTps;
    private transient Counter outBps;
    private transient SimpleGauge latencyGauge;
    private transient DoubleGauge dupRatioGauge;
    private transient long inputCount = 0;
    private transient long lastOutputTime;
    private TimeseriesRowColIndex timeseriesRowColIndex;

    public OtsTimeseriesSinkFunction(
            List<String> pkColumns, RowType rowType, OtsConnectionParams param) {
        this.rowType = rowType;
        this.param = param;
        this.defaultBatchSize = 100;
        this.defaultFlushSize = 20000;
        this.defaultFlushWriteTimeoutMs = 15000;
        this.timeseriesSchema =
                OtsTimeseriesSinkSchema.resolveTimeseriesSchema(
                        pkColumns, rowType, param.getTimeseriesSchema());

        computeRowIndex();
    }

    private void computeRowIndex() {
        Map<String, Integer> tagsColumnIndexMap = new HashMap<>();
        for (RowType.RowField tagColumn : timeseriesSchema.getTagColumns()) {
            tagsColumnIndexMap.put(tagColumn.getName(), rowType.getFieldIndex(tagColumn.getName()));
        }

        Map<String, Integer> fieldColumnIndexMap = new HashMap<>();
        for (String fieldColumn : timeseriesSchema.getFieldColumns()) {
            fieldColumnIndexMap.put(fieldColumn, rowType.getFieldIndex(fieldColumn));
        }

        this.timeseriesRowColIndex =
                new TimeseriesRowColIndex(
                        rowType.getFieldIndex(timeseriesSchema.getMeasurementColumn()),
                        rowType.getFieldIndex(timeseriesSchema.getDatasourceColumn()),
                        tagsColumnIndexMap,
                        rowType.getFieldIndex(timeseriesSchema.getTimestampColumn()),
                        fieldColumnIndexMap);
    }

    @Override
    public void open(Configuration configuration) {
        LOG.info(
                "init ots client success, instance {} and table {}",
                param.getInstanceName(),
                param.getTableName());

        this.futureBuffer = new ArrayList<>();
        lastOutputTime = System.currentTimeMillis();

        // Initialize metrics with proper naming and grouping
        outTps = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("numRecordsOut");
        outBps = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("numBytesOut");
        latencyGauge = new SimpleGauge();
        getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .gauge("writeLatency", latencyGauge);
        dupRatioGauge = new DoubleGauge();
        getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .gauge(DUPLICATE_RATIO, dupRatioGauge);
    }

    @Override
    public void invoke(RowData row, Context context) {
        switch (row.getRowKind()) {
            case INSERT:
            case UPDATE_AFTER:
            case UPDATE_BEFORE:
                addRow(row);
                break;
            case DELETE:
                LOG.warn("Ignore delete in timeseries table");
                break;
            default:
                throw new UnsupportedOperationException(
                        "Unsupported row kind: " + row.getRowKind());
        }
    }

    public void addRow(RowData row) {
        inputCount++;
        Map<String, String> tags = buildTimeseriesRowTags(row);
        // 通过measurementName、dataSource和tags构建TimeseriesKey。
        TimeseriesKey timeseriesKey =
                new TimeseriesKey(
                        row.getString(timeseriesRowColIndex.getMeasurementColumnIndex()).toString(),
                        row.getString(timeseriesRowColIndex.getDataSourceColumnIndex()).toString(),
                        tags);
        // 指定timeseriesKey和timeInUs创建timeseriesRow。
        TimeseriesRow timeseriesRow =
                new TimeseriesRow(
                        timeseriesKey,
                        row.getLong(timeseriesRowColIndex.getTimestampColumnIndex()));
        if (timeseriesRow.getTimeInUs() < 0) {
            LOG.warn(
                    "Timestamp in timeseriesRow can not be negative : {}.",
                    timeseriesRow.getTimeInUs());
            return;
        }
        // 增加数据值（field）。
        for (String fieldColumn : timeseriesSchema.getFieldColumns()) {
            int valueIndex = timeseriesRowColIndex.getFieldColumnIndexMap().get(fieldColumn);
            if (!row.isNullAt(valueIndex)) {
                timeseriesRow.addField(fieldColumn, getColumnValue(valueIndex, row));
            }
        }
        TimeseriesTableRow rowInTable = new TimeseriesTableRow(timeseriesRow, param.getTableName());
        Future<TimeseriesWriterResult> future =
                getWriterProvider().getClient().addTimeseriesRowChangeWithFuture(rowInTable);
        futureBuffer.add(future);

        if (inputCount >= defaultFlushSize
                || System.currentTimeMillis() - this.lastOutputTime > defaultFlushWriteTimeoutMs) {
            sync();
        }
    }

    private Map<String, String> buildTimeseriesRowTags(RowData row) {
        Map<String, String> tags = new HashMap<>();
        for (RowType.RowField tagColumn : timeseriesSchema.getTagColumns()) {
            if (tagColumn.getType().getTypeRoot().equals(LogicalTypeRoot.MAP)) {
                MapData tagMap =
                        row.getMap(
                                timeseriesRowColIndex
                                        .getTagsColumnIndexMap()
                                        .get(tagColumn.getName()));
                for (int i = 0; i < tagMap.size(); i++) {
                    String tagKey = tagMap.keyArray().getString(i).toString();
                    String tagValue = tagMap.valueArray().getString(i).toString();
                    if (!tagKey.isEmpty() && !tagValue.isEmpty()) {
                        tags.put(tagKey, tagValue);
                    }
                }
            } else {
                String tagKey = tagColumn.getName();
                String tagValue =
                        row.getString(
                                        timeseriesRowColIndex
                                                .getTagsColumnIndexMap()
                                                .get(tagColumn.getName()))
                                .toString();
                if (!tagKey.isEmpty() && !tagValue.isEmpty()) {
                    tags.put(tagKey, tagValue);
                }
            }
        }
        return tags;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        sync();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // nothing to do.
    }

    private synchronized void sync() {
        long start = System.currentTimeMillis();
        writeTimeseriesData();
        long end = System.currentTimeMillis();

        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "reach timeout: "
                            + param.getBatchWriteTimeoutMs()
                            + "ms, inputCount="
                            + inputCount);
        }

        // clear status
        lastOutputTime = end;
        inputCount = 0;
        futureBuffer.clear();
    }

    private void writeTimeseriesData() {
        try {
            TimeseriesWriteDataTask task = new TimeseriesWriteDataTask(futureBuffer);
            task.call();
        } catch (Exception e) {
            LOG.error(
                    "Write timeseries data to ots table {} fail after retries",
                    param.getTableName(),
                    e);
        }
    }

    private OtsTimeseriesWriterProvider getWriterProvider() {
        if (writerProvider == null) {
            writerProvider = OtsTimeseriesWriterProvider.create(param);
        }
        return writerProvider;
    }

    @Override
    public void close() {
        try {
            sync();
        } finally {
            getWriterProvider().shutdownAndSetNull();
            LOG.info("Close ots time series writer success for table {}", param.getTableName());
        }
    }

    @VisibleForTesting
    void setFlushThreshold(int bufferSize, long batchWriteTimeoutMs) {
        this.defaultBatchSize = 1;
        this.defaultFlushSize = bufferSize;
        this.defaultFlushWriteTimeoutMs = batchWriteTimeoutMs;
    }

    @VisibleForTesting
    void setOtsTimesereisWriter(OtsTimeseriesWriterProvider writerProvider) {
        this.writerProvider = writerProvider;
    }

    @VisibleForTesting
    public OtsTimeseriesSinkSchema getTimeseriesSchema() {
        return timeseriesSchema;
    }

    private ColumnValue getColumnValue(int i, RowData row) {
        return OtsRowUtils.getColumnValue(rowType.getTypeAt(i), i, row);
    }

    public String getName() {
        return "ots";
    }

    @Override
    public String toString() {
        return getClass().getSimpleName()
                + ": "
                + param.getInstanceName()
                + "#"
                + param.getTableName();
    }

    /**
     * Simple Gauge implementation.
     */
    public static class SimpleGauge implements Gauge<Long> {
        private long value;

        public void report(long value) {
            this.value = value;
        }

        @Override
        public Long getValue() {
            return value;
        }
    }

    /**
     * Double {@link Gauge}.
     */
    public static class DoubleGauge implements Gauge<Double> {
        private double value;

        void report(double value) {
            this.value = value;
        }

        @Override
        public Double getValue() {
            return value;
        }
    }

    private class TimeseriesWriteDataTask implements Callable<TimeseriesWriterResult> {
        List<Future<TimeseriesWriterResult>> futureBuffer;

        public TimeseriesWriteDataTask(List<Future<TimeseriesWriterResult>> futureBuffer) {
            this.futureBuffer = futureBuffer;
        }

        @Override
        public TimeseriesWriterResult call() {
            try {
                getWriterProvider().getClient().flush();
                List<Future<TimeseriesWriterResult>> failFutures = new ArrayList<>();
                int successCnt = 0, failedCnt = 0;
                for (Future<TimeseriesWriterResult> future : futureBuffer) {
                    TimeseriesWriterResult result = future.get();
                    successCnt += result.getSucceedRows().size();
                    if (!result.isAllSucceed()) {
                        failedCnt += result.getFailedRows().size();
                        List<TimeseriesTableRow> failedRows = new ArrayList<>();
                        for (TimeseriesWriterResult.TimeseriesRowChangeStatus failedRow :
                                result.getFailedRows()) {
                            LOG.info(
                                    String.format(
                                            "Write timeseries data failed row: %s, error: %s",
                                            failedRow
                                                    .getTimeseriesTableRow()
                                                    .getTimeseriesRow()
                                                    .toString(),
                                            failedRow.getException().toString()));
                            failedRows.add(failedRow.getTimeseriesTableRow());
                        }
                        Future<TimeseriesWriterResult> failFuture =
                                getWriterProvider()
                                        .getClient()
                                        .addTimeseriesRowChangeWithFuture(failedRows);
                        failFutures.add(failFuture);
                    }
                }
                futureBuffer = failFutures;
                if (outTps != null) {
                    outTps.inc(successCnt);
                }
                if (outBps != null) {
                    // rough estimate, each row regard as 1000 bytes
                    outBps.inc(successCnt * 1000L);
                }

                if (failedCnt == 0) {
                    LOG.info(
                            String.format(
                                    "Write timeseries data succeed, success rows: %d", successCnt));
                    return null;
                } else {
                    LOG.warn(
                            String.format(
                                    "Write timeseries data failed, wait retry, success rows count: %d, failed rows count: %d",
                                    successCnt, failedCnt));
                    throw new FlinkRuntimeException("Write timeseries data failed: " + failedCnt);
                }
            } catch (TableStoreException e) {
                LOG.error("Write timeseries data with an exception", e);
                if (e.getErrorCode().equals(ErrorCode.AUTHORIZATION_FAILURE)) {
                    getWriterProvider().getClient(true, true);
                }
                throw e;
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
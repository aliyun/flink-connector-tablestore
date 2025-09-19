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

import java.util.List;
import java.util.Map;

import com.aliyun.ots.connector.params.OtsConnectionParams;
import com.aliyun.ots.connector.util.OtsRowUtils;

import com.alicloud.openservices.tablestore.model.ColumnType;
import com.alicloud.openservices.tablestore.model.ColumnValue;
import com.alicloud.openservices.tablestore.model.DescribeTableRequest;
import com.alicloud.openservices.tablestore.model.DescribeTableResponse;
import com.alicloud.openservices.tablestore.model.PrimaryKey;
import com.alicloud.openservices.tablestore.model.PrimaryKeyBuilder;
import com.alicloud.openservices.tablestore.model.PrimaryKeyType;
import com.alicloud.openservices.tablestore.model.PrimaryKeyValue;
import com.alicloud.openservices.tablestore.model.RowChange;
import com.alicloud.openservices.tablestore.model.RowDeleteChange;
import com.alicloud.openservices.tablestore.model.RowPutChange;
import com.alicloud.openservices.tablestore.model.RowUpdateChange;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ots {@link SinkFunction} implementation that put sink data to OTS table .
 */
public class OtsSinkFunction extends RichSinkFunction<RowData> implements CheckpointedFunction {

    private static final long serialVersionUID = 2L;
    private static final Logger LOG = LoggerFactory.getLogger(OtsSinkFunction.class);

    private final RowType rowType;
    private final OtsConnectionParams param;
    private final List<String> valueColumns;
    private final List<String> pkColumns;

    private transient OtsClientProvider clientProvider = null;
    private transient TableStoreWriterProvider writerProvider = null;
    private transient Counter outTps;
    private transient Counter outBps;
    private transient Counter outErrCounter;
    private transient Counter rowPutCounter;
    private transient Counter rowUpdateCounter;
    private transient Counter rowDeleteCounter;

    public OtsSinkFunction(List<String> pkColumns, RowType rowType, OtsConnectionParams param) {
        this.rowType = rowType;
        this.param = param;
        this.pkColumns = pkColumns;
        this.valueColumns = getValueColumnList();
    }

    @VisibleForTesting
    void setOtsClientProvider(OtsClientProvider provider) {
        this.clientProvider = provider;
    }

    @VisibleForTesting
    void setWriterProvider(TableStoreWriterProvider provider) {
        this.writerProvider = provider;
    }

    @Override
    public void open(Configuration configuration) {
        LOG.info(
                "init ots client success, instance {} and table {}",
                param.getInstanceName(),
                param.getTableName());

        if (param.isCheckSinkTableMeta()) {
            checkMeta();
        }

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
        outErrCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("numRecordsOutErrors");

        rowPutCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("putRowCounts");
        rowUpdateCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("updateRowCounts");
        rowDeleteCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("output")
                .addGroup("ots")
                .counter("deleteRowCounts");
    }

    @Override
    public void invoke(RowData row, Context context) throws Exception {
        // Check for async write failures before processing new data
        getTableStoreWriter().checkAsyncException();

        switch (row.getRowKind()) {
            case INSERT:
            case UPDATE_AFTER:
                updateRowAddColumns(row);
                break;
            case DELETE:
                updateRowDeleteColumns(row);
                break;
            case UPDATE_BEFORE:
                return;
            default:
                throw new UnsupportedOperationException(
                        "Unsupported row kind: " + row.getRowKind());
        }
    }

    public void updateRowAddColumns(RowData row) {
        PrimaryKey primaryKey = createPrimaryKey(row);

        switch (param.getOverwriteMode()) {
            case PUT:
                RowPutChange rowPutChange = new RowPutChange(param.getTableName(), primaryKey);
                updateRowChange(rowPutChange, row);
                rowPutCounter.inc();
                getTableStoreWriter().getClient().addRowChange(rowPutChange);
                break;
            case UPDATE:
                RowUpdateChange rowUpdateChange =
                        new RowUpdateChange(param.getTableName(), primaryKey);
                updateRowChange(rowUpdateChange, row);
                if (rowUpdateChange.getColumnsToUpdate().size() > 0) {
                    rowUpdateCounter.inc();
                    getTableStoreWriter().getClient().addRowChange(rowUpdateChange);
                }
                break;
        }
    }

    private void updateRowDeleteColumns(RowData row) {
        if (param.getAutoIncrementKey() != null) {
            return;
        }
        if (param.isIgnoreDelete()) {
            return;
        }
        if (param.isDynamicColumnSink()) {
            return;
        }
        PrimaryKey primaryKey = createPrimaryKey(row);
        RowDeleteChange rowDeleteChange = new RowDeleteChange(param.getTableName(), primaryKey);
        rowDeleteCounter.inc();
        getTableStoreWriter().getClient().addRowChange(rowDeleteChange);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // Check for async write failures before flushing
        getTableStoreWriter().checkAsyncException();

        getTableStoreWriter().getClient().flush();

        // Check again after flush to catch any failures during flush
        getTableStoreWriter().checkAsyncException();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // nothing to do.
    }

    @Override
    public void close() {
        getClientProvider().shutdownAndSetNull();
        getTableStoreWriter().closeClient();
        LOG.info("Close ots client success for table {}", param.getTableName());
    }

    private void updateDynamicRowChange(RowChange rowChange, RowData row) {
        // 动态列模式下，属性列名称字段
        int columnNameIndex = pkColumns.size();
        if (row.isNullAt(columnNameIndex)) {
            LOG.error(
                    "In dynamic column sink mode, the column name is null. RowChange: {}",
                    rowChange.getPrimaryKey().toString());
            throw new RuntimeException(
                    "Dynamic column name is null for table: " + param.getTableName());
        }

        ColumnValue columnName = getColumnValue(columnNameIndex, row);
        if (columnName.getType() != ColumnType.STRING) {
            LOG.error(
                    "In Dynamic column sink mode, "
                            + "the type of column name should be string, actually : {}, column : {}.",
                    columnName.getType(),
                    columnName.jsonize());
            throw new RuntimeException(
                    "Dynamic column name type should be string, but is: " + columnName.getType());
        }

        RowUpdateChange updateChange = (RowUpdateChange) rowChange;
        // 动态列模式下，属性列值字段
        int valueColumnIndex = pkColumns.size() + 1;
        if (row.isNullAt(valueColumnIndex)) {
            updateChange.deleteColumns(columnName.asString());
            return;
        }

        ColumnValue columnValue = getColumnValue(valueColumnIndex, row);

        int timestampColumnIndex = pkColumns.size() + 2;
        long timestamp = -1;
        if (row.getArity() > timestampColumnIndex && !row.isNullAt(timestampColumnIndex)) {
            ColumnValue timestampValue = getColumnValue(timestampColumnIndex, row);
            if (timestampValue.getType() == ColumnType.INTEGER) {
                timestamp = timestampValue.asLong();
            } else {
                LOG.error(
                        "In Dynamic column sink mode, "
                                + "the type of timestamp should be int, actually : {}, column : {}.",
                        timestampValue.getType(),
                        timestampValue.jsonize());
                throw new RuntimeException(
                        "Dynamic column timestamp type should be integer, but is: " + timestampValue.getType());
            }
        }

        if (timestamp > 0) {
            updateChange.put(columnName.asString(), columnValue, timestamp);
        } else if (param.getTimestamp() > 0) {
            updateChange.put(columnName.asString(), columnValue, param.getTimestamp());
        } else {
            updateChange.put(columnName.asString(), columnValue);
        }
    }

    private void updateRowChange(RowChange rowChange, RowData row) {
        if (param.isDynamicColumnSink()) {
            updateDynamicRowChange(rowChange, row);
            return;
        }

        for (String valueName : valueColumns) {
            int valueIndex = rowType.getFieldIndex(valueName);
            if (valueIndex == -1) {
                throw new RuntimeException(
                        "Attribute key error for table: " + param.getTableName() + ", column: " + valueName);
            }
            if (!row.isNullAt(valueIndex)) {
                switch (param.getOverwriteMode()) {
                    case PUT:
                        RowPutChange putChange = (RowPutChange) rowChange;
                        if (param.getTimestamp() > 0) {
                            putChange.addColumn(
                                    valueName,
                                    getColumnValue(valueIndex, row),
                                    param.getTimestamp());
                        } else {
                            putChange.addColumn(valueName, getColumnValue(valueIndex, row));
                        }
                        break;
                    case UPDATE:
                    default:
                        RowUpdateChange updateChange = (RowUpdateChange) rowChange;
                        if (param.getTimestamp() > 0) {
                            updateChange.put(
                                    valueName,
                                    getColumnValue(valueIndex, row),
                                    param.getTimestamp());
                        } else {
                            updateChange.put(valueName, getColumnValue(valueIndex, row));
                        }
                        break;
                }
            } else {
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "update ignore null value, name: {}, index: {}", valueName, valueIndex);
                }
            }
        }
    }

    private OtsClientProvider getClientProvider() {
        if (clientProvider == null) {
            clientProvider = OtsClientProvider.create(param);
        }
        return clientProvider;
    }

    private TableStoreWriterProvider getTableStoreWriter() {
        if (writerProvider == null) {
            writerProvider = TableStoreWriterProvider.create(param);
            writerProvider.setWriterCallback(outTps, outBps, outErrCounter);
        }
        return writerProvider;
    }

    @VisibleForTesting
    List<String> getValueColumnList() {
        List<String> columnList = param.getValueColumnList();
        if (columnList != null && !columnList.isEmpty()) {
            return columnList;
        }

        columnList = rowType.getFieldNames();
        for (String key : pkColumns) {
            columnList.remove(key);
        }
        return columnList;
    }

    private PrimaryKeyValue getPrimaryKeyValue(int i, RowData row) {
        return OtsRowUtils.getPrimaryKeyValue(rowType.getTypeAt(i), i, row);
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

    public PrimaryKey createPrimaryKey(RowData row) {
        PrimaryKeyBuilder keyBuilder = PrimaryKeyBuilder.createPrimaryKeyBuilder();
        for (String pkName : pkColumns) {
            int pkIndex = rowType.getFieldIndex(pkName);
            if (pkIndex == -1) {
                throw new RuntimeException(
                        "Primary key error for table: " + param.getTableName() + ", key: " + pkName);
            }
            try {
                keyBuilder.addPrimaryKeyColumn(pkName, getPrimaryKeyValue(pkIndex, row));
            } catch (Exception e) {
                throw new RuntimeException(
                        "Primary key is null for table: " + param.getTableName() + ", key: " + pkName);
            }
        }
        if (param.getAutoIncrementKey() != null) {
            keyBuilder.addPrimaryKeyColumn(
                    param.getAutoIncrementKey(), PrimaryKeyValue.AUTO_INCREMENT);
        }
        return keyBuilder.build();
    }

    private void checkMeta() {
        DescribeTableResponse response;
        try {
            response =
                    getClientProvider()
                            .getClient()
                            .describeTable(new DescribeTableRequest(param.getTableName()));
        } catch (Exception e) {
            LOG.error("Describe ots sink table error.", e);
            throw new IllegalArgumentException(
                    String.format("Describe ots sink table error. %s", e.getMessage()));
        }
        Map<String, PrimaryKeyType> primaryKeyTypeMap = response.getTableMeta().getPrimaryKeyMap();

        int pkSize = pkColumns.size();
        // if auto increment key is set, add 1 to pkSize
        if (param.getAutoIncrementKey() != null) {
            pkSize += 1;
        }
        if (primaryKeyTypeMap.size() != pkSize) {
            LOG.error(
                    "Primary key size of ots sink table does not match, expect: {}, actually: {}.",
                    primaryKeyTypeMap.size(),
                    pkSize);
            throw new IllegalArgumentException(
                    String.format(
                            "Primary key size of ots sink table does not match, expect: %s, actually: %s.",
                            primaryKeyTypeMap.size(), pkSize));
        }

        for (int i = 0; i < pkColumns.size(); i++) {
            PrimaryKeyType typeInTable = primaryKeyTypeMap.get(pkColumns.get(i));
            if (typeInTable == null) {
                LOG.error("Primary key '{}' not exist in ots sink table.", pkColumns.get(i));
                throw new IllegalArgumentException(
                        String.format(
                                "Primary key '%s' not exist in ots sink table.", pkColumns.get(i)));
            }
        }
    }
}
package com.aliyun.ots.connector.source;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

import com.aliyun.ots.connector.enums.OtsMetadata;
import com.aliyun.ots.connector.options.OtsOptions;
import com.aliyun.ots.connector.util.OtsRowUtils;

import com.alicloud.openservices.tablestore.model.PrimaryKeyColumn;
import com.alicloud.openservices.tablestore.model.RecordColumn;
import com.alicloud.openservices.tablestore.model.StreamRecord;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parser for ots stream record.
 */
public class StreamRecordParser implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StreamRecordParser.class);

    private final List<String> allColumns;
    private final LogicalType[] columnsTypes;
    private final boolean ignoreDelete;
    private final boolean skipInvalidData;
    private final boolean outputSpecificRowType;
    private final List<String> metadataKeys;
    private final Map<String, String> streamOriginColumnMap;

    public StreamRecordParser(
            RowType rowType,
            Configuration params,
            List<String> metadataKeys,
            Map<String, String> streamOriginColumnMap) {
        this.allColumns = rowType.getFieldNames();
        this.ignoreDelete = params.getBoolean(OtsOptions.OPTIONAL_IGNORE_DELETE);
        this.skipInvalidData = params.getBoolean(OtsOptions.OPTIONAL_SKIP_INVALID);
        this.outputSpecificRowType =
                params.getBoolean(OtsOptions.OPTIONAL_OUTPUT_SPECIFIC_ROW_TYPE);
        this.columnsTypes = new LogicalType[rowType.getFieldCount()];
        for (int i = 0; i < columnsTypes.length; i++) {
            columnsTypes[i] = rowType.getTypeAt(i);
        }
        this.metadataKeys = metadataKeys;
        this.streamOriginColumnMap = streamOriginColumnMap;
    }

    public GenericRowData extractStreamRecord(StreamRecord record, Counter errorCounter) {
        if (ignoreDelete && record.getRecordType() == StreamRecord.RecordType.DELETE) {
            return null;
        }
        RowKind rowKind = RowKind.INSERT;
        if (outputSpecificRowType) {
            rowKind = getRowKind(record);
        }
        GenericRowData resultRow =
                new GenericRowData(rowKind, allColumns.size() + metadataKeys.size());
        // clear row
        for (int i = 0; i < resultRow.getArity(); i++) {
            resultRow.setField(i, null);
        }
        int colIdx = -1;
        Map<String, RecordColumn> recordColumnMap = OtsRowUtils.recordMap(record.getColumns());
        Map<String, RecordColumn> recordOriginColumnMap =
                OtsRowUtils.recordMap(record.getOriginColumns());
        for (String columnName : allColumns) {
            colIdx++;
            // ots attribute column name will not be duplicated with primary key column name
            PrimaryKeyColumn primaryKeyColumn =
                    record.getPrimaryKey().getPrimaryKeyColumn(columnName);
            if (null != primaryKeyColumn) {
                Object obj =
                        OtsRowUtils.deserializePrimaryValue(
                                primaryKeyColumn.getValue(), columnsTypes[colIdx]);
                resultRow.setField(colIdx, obj);
                continue;
            }

            RecordColumn column;
            if (streamOriginColumnMap.containsKey(columnName)) {
                String originColumnName = streamOriginColumnMap.get(columnName);
                column = recordOriginColumnMap.get(originColumnName);
            } else {
                column = recordColumnMap.get(columnName);
            }

            if (column != null) {
                if (column.getColumnType() == RecordColumn.ColumnType.PUT) {
                    try {
                        Object obj =
                                OtsRowUtils.deserializeToInnerValue(
                                        column.getColumn().getValue(), columnsTypes[colIdx]);
                        resultRow.setField(colIdx, obj);
                    } catch (IllegalStateException e) {
                        if (errorCounter != null) {
                            errorCounter.inc();
                        }
                        LOG.error(
                                String.format(
                                        "Parse columnValue for %s failed, %s",
                                        column.getColumn().toString(), e));
                        if (skipInvalidData) {
                            return null;
                        } else {
                            throw e;
                        }
                    }
                }
            }
        }
        for (String metadataKey : metadataKeys) {
            colIdx++;
            if (metadataKey.equals(OtsMetadata.TYPE.getKey())) {
                resultRow.setField(colIdx, StringData.fromString(record.getRecordType().name()));
            } else if (metadataKey.equals(OtsMetadata.TIMESTAMP.getKey())) {
                resultRow.setField(colIdx, record.getSequenceInfo().getTimestamp());
            } else if (metadataKey.equals(OtsMetadata.EPOCH.getKey())) {
                resultRow.setField(colIdx, record.getSequenceInfo().getEpoch());
            } else if (metadataKey.equals(OtsMetadata.ROW_INDEX.getKey())) {
                resultRow.setField(colIdx, record.getSequenceInfo().getRowIndex());
            } else {
                LOG.error(String.format("Not supported ots metadata key named %s", metadataKey));
                throw new IllegalArgumentException(
                        String.format("Not supported ots metadata key named %s", metadataKey));
            }
        }
        return resultRow;
    }

    private RowKind getRowKind(StreamRecord record) {
        if (record.getRecordType() == StreamRecord.RecordType.DELETE) {
            return RowKind.DELETE;
        } else if (record.getRecordType() == StreamRecord.RecordType.PUT) {
            return RowKind.INSERT;
        } else {
            return RowKind.UPDATE_AFTER;
        }
    }
}
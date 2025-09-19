package com.aliyun.ots.connector.util;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.alicloud.openservices.tablestore.model.ColumnValue;
import com.alicloud.openservices.tablestore.model.PrimaryKeyType;
import com.alicloud.openservices.tablestore.model.PrimaryKeyValue;
import com.alicloud.openservices.tablestore.model.RecordColumn;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

/**
 * Utility class for converting between Flink RowData and OTS data types
 */
public class OtsRowUtils {

    public static PrimaryKeyValue getPrimaryKeyValue(LogicalType t, int i, RowData row) {
        if (row.isNullAt(i)) {
            throw new RuntimeException("PK should not be null!");
        }
        switch (t.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return PrimaryKeyValue.fromBinary(row.getBinary(i));
            case CHAR:
            case VARCHAR:
                return PrimaryKeyValue.fromString(row.getString(i).toString());
            case TINYINT:
                return PrimaryKeyValue.fromLong(row.getByte(i));
            case SMALLINT:
                return PrimaryKeyValue.fromLong(row.getShort(i));
            case INTEGER:
                return PrimaryKeyValue.fromLong(row.getInt(i));
            case BIGINT:
                return PrimaryKeyValue.fromLong(row.getLong(i));
            default:
                throw new IllegalArgumentException(
                        "OTS primary key only accept "
                                + "String, Integer, byte array types, but is "
                                + t);
        }
    }

    public static ColumnValue getColumnValue(LogicalType t, int i, RowData row) {
        if (row.isNullAt(i)) {
            throw new RuntimeException("Should check before. Value should not be null here!");
        }
        switch (t.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return ColumnValue.fromBinary(row.getBinary(i));
            case CHAR:
            case VARCHAR:
                return ColumnValue.fromString(row.getString(i).toString());
            case TINYINT:
                return ColumnValue.fromLong(row.getByte(i));
            case SMALLINT:
                return ColumnValue.fromLong(row.getShort(i));
            case INTEGER:
                return ColumnValue.fromLong(row.getInt(i));
            case BIGINT:
                return ColumnValue.fromLong(row.getLong(i));
            case FLOAT:
                return ColumnValue.fromDouble(row.getFloat(i));
            case DOUBLE:
                return ColumnValue.fromDouble(row.getDouble(i));
            case BOOLEAN:
                return ColumnValue.fromBoolean(row.getBoolean(i));
            default:
                throw new IllegalArgumentException(
                        "OTS column type only accept "
                                + "String, Integer, Boolean, Double, Binary types, but is "
                                + t);
        }
    }

    public static Object deserializePrimaryValue(PrimaryKeyValue value, LogicalType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return value.asBinary();
            case CHAR:
            case VARCHAR:
                return StringData.fromString(value.asString());
            case TINYINT:
                return (byte) value.asLong();
            case SMALLINT:
                return (short) value.asLong();
            case INTEGER:
                return (int) value.asLong();
            case BIGINT:
                return value.asLong();
            default:
                throw new IllegalArgumentException(
                        "OTS primary key only accept "
                                + "String, Integer, byte array types, but is "
                                + type);
        }
    }

    public static Object deserializeToInnerValue(ColumnValue value, LogicalType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return value.asBinary();
            case CHAR:
            case VARCHAR:
                return StringData.fromString(value.asString());
            case TINYINT:
                return (byte) value.asLong();
            case SMALLINT:
                return (short) value.asLong();
            case INTEGER:
                return (int) value.asLong();
            case BIGINT:
                return value.asLong();
            case FLOAT:
                return (float) value.asDouble();
            case DOUBLE:
                return value.asDouble();
            case BOOLEAN:
                return value.asBoolean();
            default:
                throw new IllegalArgumentException(
                        "OTS column type only accept "
                                + "String, Integer, Boolean, Double, Binary types, but is "
                                + type);
        }
    }

    public static PrimaryKeyType toPrimaryKeyType(LogicalType t) {
        LogicalTypeRoot root = t.getTypeRoot();
        // using if-else to keep compatible with 'ververica-compatibility-testing' (JDK 11)
        if (root == LogicalTypeRoot.BINARY || root == LogicalTypeRoot.VARBINARY) {
            return PrimaryKeyType.BINARY;
        }
        if (root == LogicalTypeRoot.CHAR || root == LogicalTypeRoot.VARCHAR) {
            return PrimaryKeyType.STRING;
        }
        if (root == LogicalTypeRoot.TINYINT
                || root == LogicalTypeRoot.SMALLINT
                || root == LogicalTypeRoot.INTEGER
                || root == LogicalTypeRoot.BIGINT) {
            return PrimaryKeyType.INTEGER;
        }

        throw new IllegalArgumentException(
                "OTS primary key only accept " + "String, Integer, byte array types, but is " + t);
    }

    /**
     * Convert list of RecordColumn to map for easy access
     */
    public static Map<String, RecordColumn> recordMap(List<RecordColumn> columns) {
        Map<String, RecordColumn> map = new HashMap<>();
        if (columns != null) {
            for (RecordColumn column : columns) {
                map.put(column.getColumn().getName(), column);
            }
        }
        return map;
    }
}
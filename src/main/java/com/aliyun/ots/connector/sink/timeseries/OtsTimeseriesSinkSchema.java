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

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.table.types.logical.RowType;

/**
 * OTS timeseries sink schema resolver.
 */
public class OtsTimeseriesSinkSchema {
    private final String measurementColumn;
    private final String datasourceColumn;
    private final List<RowType.RowField> tagColumns;
    private final String timestampColumn;
    private final List<String> fieldColumns;

    public OtsTimeseriesSinkSchema(
            String measurementColumn,
            String datasourceColumn,
            List<RowType.RowField> tagColumns,
            String timestampColumn,
            List<String> fieldColumns) {
        this.measurementColumn = measurementColumn;
        this.datasourceColumn = datasourceColumn;
        this.tagColumns = tagColumns;
        this.timestampColumn = timestampColumn;
        this.fieldColumns = fieldColumns;
    }

    public static OtsTimeseriesSinkSchema resolveTimeseriesSchema(
            List<String> pkColumns, RowType rowType, String timeseriesSchemaJson) {

        if (timeseriesSchemaJson == null || timeseriesSchemaJson.isEmpty()) {
            // Default schema mapping
            return createDefaultSchema(pkColumns, rowType);
        }

        try {
            // Simple JSON parsing without Jackson dependency
            String measurementColumn = extractJsonValue(timeseriesSchemaJson, "measurement");
            String datasourceColumn = extractJsonValue(timeseriesSchemaJson, "datasource");
            String timestampColumn = extractJsonValue(timeseriesSchemaJson, "timestamp");

            List<RowType.RowField> tagColumns = new ArrayList<>();
            List<String> tagNames = extractJsonArray(timeseriesSchemaJson, "tags");
            for (String tagName : tagNames) {
                RowType.RowField field = findFieldByName(rowType, tagName);
                if (field != null) {
                    tagColumns.add(field);
                }
            }

            List<String> fieldColumns = extractJsonArray(timeseriesSchemaJson, "fields");

            return new OtsTimeseriesSinkSchema(
                    measurementColumn, datasourceColumn, tagColumns, timestampColumn, fieldColumns);
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse timeseries schema: " + timeseriesSchemaJson, e);
        }
    }

    private static OtsTimeseriesSinkSchema createDefaultSchema(List<String> pkColumns, RowType rowType) {
        // Default mapping: assume first column is measurement, second is datasource, etc.
        List<String> fieldNames = rowType.getFieldNames();

        String measurementColumn = fieldNames.size() > 0 ? fieldNames.get(0) : "measurement";
        String datasourceColumn = fieldNames.size() > 1 ? fieldNames.get(1) : "datasource";
        String timestampColumn = "timestamp";

        List<RowType.RowField> tagColumns = new ArrayList<>();
        List<String> fieldColumns = new ArrayList<>();

        // Add remaining columns as field columns
        for (int i = 2; i < fieldNames.size(); i++) {
            String columnName = fieldNames.get(i);
            if (!columnName.equals(timestampColumn)) {
                fieldColumns.add(columnName);
            }
        }

        return new OtsTimeseriesSinkSchema(
                measurementColumn, datasourceColumn, tagColumns, timestampColumn, fieldColumns);
    }

    private static RowType.RowField findFieldByName(RowType rowType, String fieldName) {
        for (RowType.RowField field : rowType.getFields()) {
            if (field.getName().equals(fieldName)) {
                return field;
            }
        }
        return null;
    }

    public String getMeasurementColumn() {
        return measurementColumn;
    }

    public String getDatasourceColumn() {
        return datasourceColumn;
    }

    public List<RowType.RowField> getTagColumns() {
        return tagColumns;
    }

    public String getTimestampColumn() {
        return timestampColumn;
    }

    public List<String> getFieldColumns() {
        return fieldColumns;
    }

    // Simple JSON parsing methods without Jackson dependency
    private static String extractJsonValue(String json, String key) {
        String pattern = "\"" + key + "\"\\s*:\\s*\"([^\"]+)\"";
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(pattern);
        java.util.regex.Matcher m = p.matcher(json);
        if (m.find()) {
            return m.group(1);
        }
        return null;
    }

    private static List<String> extractJsonArray(String json, String key) {
        List<String> result = new ArrayList<>();
        String pattern = "\"" + key + "\"\\s*:\\s*\\[([^\\]]+)\\]";
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(pattern);
        java.util.regex.Matcher m = p.matcher(json);
        if (m.find()) {
            String arrayContent = m.group(1);
            String[] items = arrayContent.split(",");
            for (String item : items) {
                String cleanItem = item.trim().replaceAll("\"", "");
                if (!cleanItem.isEmpty()) {
                    result.add(cleanItem);
                }
            }
        }
        return result;
    }
}
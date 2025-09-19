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

import java.util.Map;

/**
 * Timeseries row column index mapping.
 */
public class TimeseriesRowColIndex {
    private final int measurementColumnIndex;
    private final int dataSourceColumnIndex;
    private final Map<String, Integer> tagsColumnIndexMap;
    private final int timestampColumnIndex;
    private final Map<String, Integer> fieldColumnIndexMap;

    public TimeseriesRowColIndex(
            int measurementColumnIndex,
            int dataSourceColumnIndex,
            Map<String, Integer> tagsColumnIndexMap,
            int timestampColumnIndex,
            Map<String, Integer> fieldColumnIndexMap) {
        this.measurementColumnIndex = measurementColumnIndex;
        this.dataSourceColumnIndex = dataSourceColumnIndex;
        this.tagsColumnIndexMap = tagsColumnIndexMap;
        this.timestampColumnIndex = timestampColumnIndex;
        this.fieldColumnIndexMap = fieldColumnIndexMap;
    }

    public int getMeasurementColumnIndex() {
        return measurementColumnIndex;
    }

    public int getDataSourceColumnIndex() {
        return dataSourceColumnIndex;
    }

    public Map<String, Integer> getTagsColumnIndexMap() {
        return tagsColumnIndexMap;
    }

    public int getTimestampColumnIndex() {
        return timestampColumnIndex;
    }

    public Map<String, Integer> getFieldColumnIndexMap() {
        return fieldColumnIndexMap;
    }
}
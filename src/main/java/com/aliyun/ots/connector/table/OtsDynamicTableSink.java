package com.aliyun.ots.connector.table;

import com.aliyun.ots.connector.params.OtsConnectionParams;
import com.aliyun.ots.connector.sink.OtsSinkFunction;

import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkFunctionProvider;
import org.apache.flink.types.RowKind;

/**
 * OTS dynamic table sink implementation
 */
public class OtsDynamicTableSink implements DynamicTableSink {

    private final ResolvedSchema resolvedSchema;
    private final OtsConnectionParams connectionParams;

    public OtsDynamicTableSink(ResolvedSchema resolvedSchema, OtsConnectionParams connectionParams) {
        this.resolvedSchema = resolvedSchema;
        this.connectionParams = connectionParams;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        return ChangelogMode.newBuilder()
                .addContainedKind(RowKind.INSERT)
                .addContainedKind(RowKind.UPDATE_AFTER)
                .addContainedKind(RowKind.DELETE)
                .build();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        OtsSinkFunction sinkFunction = new OtsSinkFunction(
                resolvedSchema.getPrimaryKey().isPresent()
                        ? resolvedSchema.getPrimaryKey().get().getColumns()
                        : java.util.Collections.emptyList(),
                (org.apache.flink.table.types.logical.RowType) resolvedSchema.toPhysicalRowDataType().getLogicalType(),
                connectionParams);
        return SinkFunctionProvider.of(sinkFunction);
    }

    @Override
    public DynamicTableSink copy() {
        return new OtsDynamicTableSink(resolvedSchema, connectionParams);
    }

    @Override
    public String asSummaryString() {
        return "OTS Table Sink";
    }
}
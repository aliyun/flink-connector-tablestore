package com.aliyun.ots.connector.table;

import java.util.ArrayList;
import java.util.List;

import com.aliyun.ots.connector.params.OtsConnectionParams;
import com.aliyun.ots.connector.source.OtsSource;

import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

/**
 * OTS dynamic table source implementation
 */
public class OtsDynamicTableSource implements ScanTableSource {

    private final ResolvedSchema resolvedSchema;
    private final OtsConnectionParams connectionParams;

    public OtsDynamicTableSource(ResolvedSchema resolvedSchema, OtsConnectionParams connectionParams) {
        this.resolvedSchema = resolvedSchema;
        this.connectionParams = connectionParams;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        if (connectionParams.isOutputSpecificRowType()) {
            return ChangelogMode.newBuilder()
                    .addContainedKind(RowKind.INSERT)
                    .addContainedKind(RowKind.UPDATE_AFTER)
                    .addContainedKind(RowKind.DELETE)
                    .build();
        } else {
            return ChangelogMode.insertOnly();
        }
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
        // Extract RowType from ResolvedSchema
        RowType rowType = (RowType) resolvedSchema.toPhysicalRowDataType().getLogicalType();

        // Prepare metadata keys (empty for now, can be configured later)
        List<String> metadataKeys = new ArrayList<>();

        // Create OtsSource with proper parameters
        OtsSource otsSource = new OtsSource(rowType, connectionParams, metadataKeys);

        // Use SourceProvider instead of SourceFunctionProvider for new Source API
        return SourceProvider.of(otsSource);
    }

    @Override
    public DynamicTableSource copy() {
        return new OtsDynamicTableSource(resolvedSchema, connectionParams);
    }

    @Override
    public String asSummaryString() {
        return "OTS Table Source";
    }
}
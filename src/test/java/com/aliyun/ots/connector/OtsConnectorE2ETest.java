package com.aliyun.ots.connector;

import com.alicloud.openservices.tablestore.SyncClient;
import com.alicloud.openservices.tablestore.TunnelClient;
import com.alicloud.openservices.tablestore.model.*;
import com.alicloud.openservices.tablestore.model.tunnel.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/**
 * End-to-end test for OTS Flink Connector
 * Tests the complete flow: source wide column table -> Flink processing -> sink wide column table
 */
public class OtsConnectorE2ETest {

    private static final Logger LOG = LoggerFactory.getLogger(OtsConnectorE2ETest.class);

    // OTS connection parameters
    private static final String ENDPOINT = "";
    private static final String INSTANCE_NAME = "";
    private static final String ACCESS_KEY_ID = "";
    private static final String ACCESS_KEY_SECRET = "";

    // Test table names (with timestamp to avoid conflicts)
    private final String sourceTableName = "ots_e2e_source_" + System.currentTimeMillis();
    private final String sinkTableName = "ots_e2e_sink_" + System.currentTimeMillis();
    private final String tunnelName = "ots_e2e_tunnel_" + System.currentTimeMillis();

    private SyncClient otsClient;
    private TunnelClient tunnelClient;
    private StreamTableEnvironment tableEnv;

    @Before
    public void setUp() throws Exception {
        LOG.info("Setting up OTS E2E test with source table: {}, sink table: {}, tunnel: {}", 
                sourceTableName, sinkTableName, tunnelName);

        // Initialize OTS clients
        otsClient = new SyncClient(ENDPOINT, ACCESS_KEY_ID, ACCESS_KEY_SECRET, INSTANCE_NAME);
        tunnelClient = new TunnelClient(ENDPOINT, ACCESS_KEY_ID, ACCESS_KEY_SECRET, INSTANCE_NAME);

        // Initialize Flink environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // Use single parallelism for testing
        
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        tableEnv = StreamTableEnvironment.create(env, settings);

        // Create OTS tables and tunnel
        createOtsTables();
        createTunnel();
        
        // Wait a bit for table creation to complete
        Thread.sleep(10000);
    }

    @After
    public void tearDown() throws Exception {
        LOG.info("Cleaning up OTS E2E test resources");

        try {
            // Delete tunnel
            tunnelClient.deleteTunnel(new DeleteTunnelRequest(sourceTableName, tunnelName));
            LOG.info("Deleted tunnel: {}", tunnelName);
        } catch (Exception e) {
            LOG.warn("Failed to delete tunnel: {}", tunnelName, e);
        }

        try {
            // Delete tables
            otsClient.deleteTable(new DeleteTableRequest(sourceTableName));
            LOG.info("Deleted source table: {}", sourceTableName);
        } catch (Exception e) {
            LOG.warn("Failed to delete source table: {}", sourceTableName, e);
        }

        try {
            otsClient.deleteTable(new DeleteTableRequest(sinkTableName));
            LOG.info("Deleted sink table: {}", sinkTableName);
        } catch (Exception e) {
            LOG.warn("Failed to delete sink table: {}", sinkTableName, e);
        }

        // Close clients
        if (tunnelClient != null) {
            tunnelClient.shutdown();
        }
        if (otsClient != null) {
            otsClient.shutdown();
        }
    }

    @Test
    public void testOtsConnectorE2E() throws Exception {
        LOG.info("Starting OTS Connector E2E test");

        // Step 1: Create Flink SQL tables
        createFlinkTables();

        // Step 2: Start Flink job asynchronously
        CompletableFuture<Void> flinkJob = startFlinkJob();

        // Step 3: Wait a bit for Flink job to start
        Thread.sleep(20000);

        // Step 4: Write test data to source table
        writeTestDataToSource();

        // Step 5: Wait for data to be processed
        LOG.info("Waiting for data to be processed...");
        Thread.sleep(60000); // Wait 60 seconds for processing

        // Step 6: Verify data in sink table
        verifyDataInSink();

        LOG.info("OTS Connector E2E test completed successfully");
    }

    private void createOtsTables() throws Exception {
        LOG.info("Creating OTS tables");

        // Create source table
        TableMeta sourceTableMeta = new TableMeta(sourceTableName);
        sourceTableMeta.addPrimaryKeyColumn("pk1", PrimaryKeyType.STRING);
        TableOptions tableOptions = new TableOptions(-1, 1);
        otsClient.createTable(new CreateTableRequest(sourceTableMeta, tableOptions));
        LOG.info("Created source table: {}", sourceTableName);

        // Create sink table
        TableMeta sinkTableMeta = new TableMeta(sinkTableName);
        sinkTableMeta.addPrimaryKeyColumn("pk1", PrimaryKeyType.STRING);
        otsClient.createTable(new CreateTableRequest(sinkTableMeta, tableOptions));
        LOG.info("Created sink table: {}", sinkTableName);
    }

    private void createTunnel() throws Exception {
        LOG.info("Creating tunnel: {}", tunnelName);
        CreateTunnelRequest request = new CreateTunnelRequest(sourceTableName, tunnelName, TunnelType.BaseAndStream);
        tunnelClient.createTunnel(request);
        LOG.info("Created tunnel: {}", tunnelName);
    }

    private void createFlinkTables() {
        LOG.info("Creating Flink SQL tables");

        // Create source table in Flink
        String createSourceTableSql = String.format(
                "CREATE TEMPORARY TABLE source_table (\n" +
                "    pk1 VARCHAR,\n" +
                "    col1 VARCHAR\n" +
                ") WITH (\n" +
                "    'connector' = 'ots',\n" +
                "    'endpoint' = '%s',\n" +
                "    'instancename' = '%s',\n" +
                "    'tablename' = '%s',\n" +
                "    'tunnelname' = '%s',\n" +
                "    'accessid' = '%s',\n" +
                "    'accesskey' = '%s',\n" +
                "    'ignoredelete' = 'false'\n" +
                ")",
                ENDPOINT, INSTANCE_NAME, sourceTableName, tunnelName, ACCESS_KEY_ID, ACCESS_KEY_SECRET
        );

        // Create sink table in Flink
        String createSinkTableSql = String.format(
                "CREATE TEMPORARY TABLE sink_table (\n" +
                "    pk1 VARCHAR,\n" +
                "    col1 VARCHAR,\n" +
                "    PRIMARY KEY (pk1) NOT ENFORCED\n" +
                ") WITH (\n" +
                "    'connector' = 'ots',\n" +
                "    'endpoint' = '%s',\n" +
                "    'instancename' = '%s',\n" +
                "    'tablename' = '%s',\n" +
                "    'accessid' = '%s',\n" +
                "    'accesskey' = '%s',\n" +
                "    'overwritemode' = 'UPDATE'\n" +
                ")",
                ENDPOINT, INSTANCE_NAME, sinkTableName, ACCESS_KEY_ID, ACCESS_KEY_SECRET
        );

        tableEnv.executeSql(createSourceTableSql);
        tableEnv.executeSql(createSinkTableSql);
        LOG.info("Created Flink SQL tables");
    }

    private CompletableFuture<Void> startFlinkJob() {
        LOG.info("Starting Flink job");
        
        String insertSql = "INSERT INTO sink_table SELECT * FROM source_table";
        TableResult result = tableEnv.executeSql(insertSql);
        
        return CompletableFuture.runAsync(() -> {
            try {
                // Let the job run for a while
                result.await(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                LOG.warn("Flink job execution interrupted", e);
            }
        });
    }

    private void writeTestDataToSource() throws Exception {
        LOG.info("Writing test data to source table");

        // Write multiple test records
        for (int i = 1; i <= 3; i++) {
            PrimaryKey pk = PrimaryKeyBuilder.createPrimaryKeyBuilder()
                    .addPrimaryKeyColumn("pk1", PrimaryKeyValue.fromString("test_key_" + i))
                    .build();

            RowPutChange rowChange = new RowPutChange(sourceTableName, pk);
            rowChange.addColumn("col1", ColumnValue.fromString("test_value_" + i));

            PutRowRequest request = new PutRowRequest(rowChange);
            otsClient.putRow(request);
            
            LOG.info("Written test data: pk1=test_key_{}, col1=test_value_{}", i, i);
        }
    }

    private void verifyDataInSink() throws Exception {
        LOG.info("Verifying data in sink table");

        // Verify each test record
        for (int i = 1; i <= 3; i++) {
            PrimaryKey pk = PrimaryKeyBuilder.createPrimaryKeyBuilder()
                    .addPrimaryKeyColumn("pk1", PrimaryKeyValue.fromString("test_key_" + i))
                    .build();

            SingleRowQueryCriteria criteria = new SingleRowQueryCriteria(sinkTableName, pk);
            criteria.setMaxVersions(1);
            
            GetRowResponse response = otsClient.getRow(new GetRowRequest(criteria));
            
            assertNotNull("Row should exist in sink table", response.getRow());
            
            String actualValue = response.getRow().getLatestColumn("col1").getValue().asString();
            String expectedValue = "test_value_" + i;
            
            assertEquals("Column value should match", expectedValue, actualValue);
            
            LOG.info("Verified data: pk1=test_key_{}, col1={}", i, actualValue);
        }

        LOG.info("All data verified successfully in sink table");
    }
}
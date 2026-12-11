/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2as400;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.db2as400.util.TestHelper;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.util.Testing;

public class As400ConnectorIT extends AbstractAsyncEngineConnectorTest {

    private static final String TABLE = "TESTT";

    @BeforeEach
    public void before() throws SQLException {
        initializeConnectorTestFramework();
        TestHelper.testConnection().execute(
                "DELETE FROM " + TABLE,
                "INSERT INTO " + TABLE + " VALUES (1, 'first')");
    }

    @Test
    public void shouldSnapshotAndStream() throws Exception {
        Testing.Print.enable();
        final var config = TestHelper.defaultConfig(TABLE);

        start(As400RpcConnector.class, config);
        assertConnectorIsRunning();

        // Wait for snapshot completion
        var records = consumeRecordsByTopic(1);

        TestHelper.testConnection().execute(
                "INSERT INTO " + TABLE + " VALUES (2, 'second')",
                "INSERT INTO " + TABLE + " VALUES (3, 'third')");

        records = consumeRecordsByTopic(2);

        assertNoRecordsToConsume();
        stopConnector();
        assertConnectorNotRunning();
    }

    @Test
    public void shouldApplyBlankCharDefaultToSchema() throws Exception {
        final String table = "TESTDEF";
        try {
            TestHelper.testConnection().execute("DROP TABLE " + table);
        }
        catch (Exception e) {
            // table did not exist
        }
        TestHelper.testConnection().execute(
                "CREATE TABLE " + table + " (ID INTEGER NOT NULL PRIMARY KEY, C4 CHAR(4) NOT NULL DEFAULT ' ')",
                "INSERT INTO " + table + " (ID) VALUES (1)");

        start(As400RpcConnector.class, TestHelper.defaultConfig(table));
        assertConnectorIsRunning();

        final var records = consumeRecordsByTopic(1);
        final var record = records.allRecordsInOrder().get(0);
        final var c4 = ((Struct) record.value()).schema().field("after").schema().field("C4").schema();

        assertThat(c4.defaultValue()).isNotNull();
        assertThat(c4.defaultValue().toString().isBlank()).isTrue();

        stopConnector();
        assertConnectorNotRunning();
        TestHelper.testConnection().execute("DROP TABLE " + table);
    }

    @Test
    public void shouldApplyBlankCharDefaultForBusinessIdentifierCode() throws Exception {
        final String schema = "F63QULDVES";
        final String table = "BUSINESS_IDENTIFIER_CODE";

        try {
            TestHelper.testConnection().execute("CREATE SCHEMA " + schema);
        }
        catch (Exception e) {
            // schema already exists
        }
        boolean created = true;
        try {
            TestHelper.testConnection().execute(
                    "CREATE TABLE " + schema + "." + table + " ("
                            + "BUSINESS_IDENTIFIER_CODE VARCHAR(11) NOT NULL PRIMARY KEY, "
                            + "BIC_DESCRIPTION VARCHAR(100) NOT NULL, "
                            + "CUSTODIAN_CODE VARCHAR(10), "
                            + "SWIFT_PLACE_CODE CHAR(4) NOT NULL DEFAULT ' ')");
            TestHelper.testConnection().execute(
                    "INSERT INTO " + schema + "." + table + " (BUSINESS_IDENTIFIER_CODE, BIC_DESCRIPTION) VALUES ('TESTBIC1', 'test')");
        }
        catch (Exception e) {
            // table already exists, use it as is and never drop it
            created = false;
        }

        try {
            start(As400RpcConnector.class, TestHelper.configForSchema(schema, table));
            assertConnectorIsRunning();

            final var records = consumeRecordsByTopic(1);
            final var record = records.allRecordsInOrder().get(0);
            final var after = ((Struct) record.value()).schema().field("after").schema();
            final var swiftPlaceCode = after.field("SWIFT_PLACE_CODE").schema();

            assertThat(swiftPlaceCode.isOptional()).isFalse();
            assertThat(swiftPlaceCode.defaultValue()).isNotNull();
            assertThat(swiftPlaceCode.defaultValue().toString().isBlank()).isTrue();

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            if (created) {
                TestHelper.testConnection().execute("DROP TABLE " + schema + "." + table);
            }
        }
    }
}

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ibmi.db2.journal.retrieve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.ibm.as400.access.AS400DataType;
import com.ibm.as400.access.AS400Text;

public class JdbcFileDecoderTest {

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", " ", "' '", "'ABCD'", "NULL" })
    public void shouldPreserveColumnDefault(String defaultValue) throws Exception {
        final Connection connection = mock(Connection.class);
        final DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        final ResultSet columns = mock(ResultSet.class);
        final ResultSet primaryKeys = mock(ResultSet.class);
        final SchemaCacheHash cache = new SchemaCacheHash();
        final JdbcFileDecoder decoder = spy(new JdbcFileDecoder(() -> connection, "DATABASE", cache, -1, -1));
        doReturn(Optional.of("BUSINESS_IDENTIFIER_CODE")).when(decoder).getLongName("SCHEMA", "BIC");
        doReturn(new AS400Text(4)).when(decoder).toDataType("SCHEMA", "BUSINESS_IDENTIFIER_CODE", "SWIFT_PLACE_CODE", "CHAR", 4, 0);
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getColumns(null, "SCHEMA", "BUSINESS_IDENTIFIER_CODE", null)).thenReturn(columns);
        when(metadata.getPrimaryKeys(null, "SCHEMA", "BUSINESS_IDENTIFIER_CODE")).thenReturn(primaryKeys);
        when(columns.next()).thenReturn(true, false);
        when(columns.getString(4)).thenReturn("SWIFT_PLACE_CODE");
        when(columns.getInt(5)).thenReturn(java.sql.Types.CHAR);
        when(columns.getString(6)).thenReturn("CHAR");
        when(columns.getInt(7)).thenReturn(4);
        when(columns.getString(13)).thenReturn(defaultValue);
        when(columns.getInt(16)).thenReturn(4);
        when(columns.getInt(17)).thenReturn(1);
        when(primaryKeys.next()).thenReturn(true, false);
        when(primaryKeys.getString(4)).thenReturn("SWIFT_PLACE_CODE");

        final SchemaCacheIF.TableInfo tableInfo = decoder.getRecordFormat("BIC", "SCHEMA").orElseThrow();
        final SchemaCacheIF.Structure column = tableInfo.getStructure().get(0);
        assertEquals(defaultValue != null, column.hasDefault());
        assertEquals(Optional.ofNullable(defaultValue), column.getDefaultValue());
        assertEquals(Optional.ofNullable(defaultValue), cache.retrieve("DATABASE", "SCHEMA", "BUSINESS_IDENTIFIER_CODE")
                .getStructure().get(0).getDefaultValue());
    }

    @Test
    public void testToDataType() throws Exception {
        final JdbcFileDecoder decoder = new JdbcFileDecoder(null, null, new SchemaCacheHash(), -1, -1);
        final AS400DataType passwordNoLength = decoder.toDataType("schem", "table", "password", "CHAR () FOR BIT DATA",
                10, 0);
        assertEquals(AS400DataType.TYPE_BYTE_ARRAY, passwordNoLength.getInstanceType());
        final AS400DataType passwordLength = decoder.toDataType("schem", "table", "password", "CHAR (20) FOR BIT DATA",
                10, 0);
        assertEquals(AS400DataType.TYPE_BYTE_ARRAY, passwordLength.getInstanceType());
        assertEquals(20, passwordLength.getByteLength());
        final AS400DataType varPasswordNoLength = decoder.toDataType("schem", "table", "password",
                "VARCHAR () FOR BIT DATA", 10, 0);
        assertEquals(-1, varPasswordNoLength.getInstanceType());
        final AS400DataType varPasswordLength = decoder.toDataType("schem", "table", "password",
                "VARCHAR (20) FOR BIT DATA", 10, 0);
        assertEquals(-1, varPasswordLength.getInstanceType());
        assertEquals(20, passwordLength.getByteLength());
    }

    @Test
    public void testForBitDataStaysBinaryWhenTranslateBinaryDisabled() throws Exception {
        // from.ccsid/to.ccsid configured, but translate binary is disabled (the default) - FOR BIT DATA
        // columns must still be decoded as raw bytes so streaming matches the JDBC driver's snapshot output
        final JdbcFileDecoder decoder = new JdbcFileDecoder(null, null, new SchemaCacheHash(), 65535, 37, false);

        final AS400DataType password = decoder.toDataType("schem", "table", "password", "CHAR () FOR BIT DATA", 10, 0);
        assertEquals(AS400DataType.TYPE_BYTE_ARRAY, password.getInstanceType());

        final AS400DataType varPassword = decoder.toDataType("schem", "table", "password", "VARCHAR () FOR BIT DATA", 10, 0);
        assertEquals(-1, varPassword.getInstanceType());
    }
}

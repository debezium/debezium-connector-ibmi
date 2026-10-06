/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2as400;

import java.time.Instant;
import java.util.Optional;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.ConfigurationNames;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.ibmi.db2.journal.retrieve.JournalProcessedPosition;
import io.debezium.ibmi.db2.journal.retrieve.RetrieveConfig;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalTableFilters;
import io.debezium.relational.Selectors.TableIdToStringMapper;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;

//TODO  can we deliver HistorizedRelationalDatabaseConnectorConfig or should it be RelationalDatabaseConnectorConfig
public class As400ConnectorConfig extends RelationalDatabaseConnectorConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(As400ConnectorTask.class);

    public static TableIdToStringMapper tableToString = x -> {
        if (x.table() != null) {
            if (x.schema() != null) {
                return String.format("%s.%s", x.schema(), x.table());
            }
            LOGGER.error("missing schema name {}, did the function expect the database.schema.table?", x);

            return x.table();
        }
        LOGGER.error("missing table name {}", x);
        return "";
    };

    private final CharSequenceTrimMode charSequenceTrimMode;
    private final SnapshotMode snapshotMode;
    private final Configuration config;
    private String incrementalTables = "";

    // used by the snapshot to limit the additional tables for a change in configuration
    private RelationalTableFilters tableFilters;

    /**
     * A field for the password to connect to the AS400. This field has no default
     * value.
     */
    public static final Field SCHEMA = Field.create(ConfigurationNames.DATABASE_CONFIG_PREFIX + "schema", "schema holding tables to capture");

    /**
     * A field for the size of buffer for fetching journal entries default 65535 (should not be smaller)
     */
    public static final Field BUFFER_SIZE = Field.create("buffer.size", "journal buffer size",
            "size of buffer for fetching journal entries default 131072 (should not be smaller)", "131072");

    /**
     * keep alive flag, should the driver use a secure connection defaults to false
     */
    public static final Field SECURE = Field.create("secure", "secure", "use secure connection", true);

    public static final Field JOURNAL_TRUSTSTORE = Field.create("journal.ssl.truststore.location")
            .withDisplayName("Journal TLS truststore location")
            .withType(Type.STRING)
            .withImportance(Importance.LOW)
            .withDescription("Path to the truststore used by the secure journal connection. If unset, JVM default trust is used.");

    public static final Field JOURNAL_TRUSTSTORE_PASSWORD = Field.create("journal.ssl.truststore.password")
            .withDisplayName("Journal TLS truststore password")
            .withType(Type.PASSWORD)
            .withImportance(Importance.LOW)
            .withDescription("Password for the journal TLS truststore.");

    /**
     * The timeout to use for sockets
     */
    public static final Field SOCKET_TIMEOUT = Field.create("socket.timeout", "socket timeout in milliseconds",
            "socket timeout", 0);

    /**
     * If the ccsid is wrong on your tables and that is the least of your problems - just correct the CCSID before using this or as a last resort...
     * This applies to all tables - everything
     * mapping from.ccsid and to.ccsid must *both* be specified
     */
    public static final Field FROM_CCSID = Field.create("from.ccsid", "from ccsid",
            "when the table indicates this from_ccsid translate to the to_ccsid setting", -1);

    public static final Field TO_CCSID = Field.create("to.ccsid", "to ccsid",
            "when the table indicates the from_ccsid translate to this to_ccsid setting", -1);

    /**
     * the jt400 jdbc driver property name (passed through as driver.translate binary) that controls
     * whether CHAR/VARCHAR FOR BIT DATA columns are returned as decoded text rather than raw bytes
     */
    public static final String TRANSLATE_BINARY_PROPERTY = "translate binary";

    public static final Field DIAGNOSTICS_FOLDER = Field.create("diagnostics.folder",
            "folder to dump failed decodings to", "used when there is a decoding failure to aid diagnostics");

    /**
     * Maximum number of journal entries to process server side
     */
    public static final Field MAX_SERVER_SIDE_ENTRIES = Field.create("max.entries", "max server side entries",
            "Maximum number of journal entries to process server side when filtering", RetrieveConfig.DEFAULT_MAX_SERVER_SIDE_ENTRIES);

    public static final long DEFAULT_MAX_JOURNAL_TIMEOUT = 60000;
    /**
     * Maximum number of journal entries to process server side
     */
    public static final Field MAX_RETRIEVAL_TIMEOUT = Field.create("max.journal.timeout", "max time to fetch the journal entries",
            "Maximum time to fetch the journal entries in ms", DEFAULT_MAX_JOURNAL_TIMEOUT);

    public static final long DEFAULT_CACHE_ADDITIONAL_DELAY = 5000;

    public static final Field JOURNAL_CACHE_ADDITIONAL_DELAY = Field.create("journal.additional.delay", "additional delay when journal caching is enabled",
            "additional journal cache delay in ms used when journal caching is enabled", DEFAULT_CACHE_ADDITIONAL_DELAY);

    public static final Field TOPIC_NAMING_STRATEGY = Field.create("topic.naming.strategy")
            .withDisplayName("Topic naming strategy class")
            .withType(Type.CLASS)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The name of the TopicNamingStrategy class that should be used to determine the topic name " +
                    "for data change, schema change, transaction, heartbeat event etc.")
            .withDefault(HostnamePrefixNamingScheme.class.getName());

    public static final Field TRIM_NON_XML_CHARSEQUENCE_FIELD_MODE = Field.create("trim.non.xml.charsequence.field.mode")
            .withDisplayName("Trim Non-XML Charsequence Field Mode")
            .withEnum(CharSequenceTrimMode.class, CharSequenceTrimMode.BOTH)
            .withImportance(Importance.LOW)
            .withDescription("An enum to control trimming the leading and trailing whitespace for non-XML columns that " +
                    "are CHAR/VARCHAR or other Character sequence types.  Defaults to both to conform to pre-existing " +
                    "functionality.  Options are none, both, leading, trailing.");

    public As400ConnectorConfig(Configuration config) {
        super(config, new SystemTablesPredicate(),
                tableToString, 1, ColumnFilterMode.SCHEMA, false);
        this.config = config;
        this.snapshotMode = SnapshotMode.parse(config.getString(SNAPSHOT_MODE), SNAPSHOT_MODE.defaultValueAsString());
        this.tableFilters = new As400NormalRelationalTableFilters(config, new SystemTablesPredicate(), tableToString);
        this.charSequenceTrimMode = CharSequenceTrimMode.parse(config.getString(TRIM_NON_XML_CHARSEQUENCE_FIELD_MODE),
                TRIM_NON_XML_CHARSEQUENCE_FIELD_MODE.defaultValueAsString());
    }

    // used by the snapshot to limit the additional tables for a change in configuration
    public As400ConnectorConfig(Configuration config, String incrementalTableFilters) {
        this(config);
        this.incrementalTables = incrementalTableFilters;
        this.tableFilters = new As400AdditionalRelationalTableFilters(
                config, new SystemTablesPredicate(), tableToString, incrementalTableFilters);
    }

    public SnapshotMode getSnapshotMode() {
        return snapshotMode;
    }

    @Override
    public Optional<? extends EnumeratedValue> getSnapshotLockingMode() {
        return Optional.empty();
    }

    public String getHostname() {
        return config.getString(HOSTNAME);
    }

    public String getUser() {
        return config.getString(USER);
    }

    public String getPassword() {
        return config.getString(PASSWORD);
    }

    public String getSchema() {
        return config.getString(SCHEMA).toUpperCase();
    }

    public Integer getJournalBufferSize() {
        return config.getInteger(BUFFER_SIZE);
    }

    public Integer getSocketTimeout() {
        return config.getInteger(SOCKET_TIMEOUT);
    }

    public Integer getMaxServerSideEntries() {
        return config.getInteger(MAX_SERVER_SIDE_ENTRIES);
    }

    public Integer getMaxRetrievalTimeout() {
        return config.getInteger(MAX_RETRIEVAL_TIMEOUT);
    }

    public Integer getFromCcsid() {
        return config.getInteger(FROM_CCSID);
    }

    public Integer getToCcsid() {
        return config.getInteger(TO_CCSID);
    }

    /**
     * the jt400 driver's "translate binary" connection property - when true the driver decodes
     * CHAR/VARCHAR FOR BIT DATA columns as text instead of raw bytes during snapshot. CDC streaming
     * must mirror this so that journal entries are not decoded as text when the snapshot would have
     * returned raw bytes (and vice versa).
     */
    public boolean getTranslateBinary() {
        final Configuration driverConfig = this.config.subset(CommonConnectorConfig.DRIVER_CONFIG_PREFIX, true);
        return driverConfig.getBoolean(TRANSLATE_BINARY_PROPERTY, false);
    }

    public boolean isSecure() {
        return config.getBoolean(SECURE);
    }

    public String getJournalTruststore() {
        return config.getString(JOURNAL_TRUSTSTORE);
    }

    public String getJournalTruststorePassword() {
        return config.getString(JOURNAL_TRUSTSTORE_PASSWORD);
    }

    public String diagnosticsFolder() {
        return config.getString(DIAGNOSTICS_FOLDER);
    }

    public Long cacheAdditionalDelay() {
        return config.getLong(JOURNAL_CACHE_ADDITIONAL_DELAY);
    }

    public JournalProcessedPosition getOffset() {
        final String receiver = config.getString(As400OffsetContext.RECEIVER);
        final String lib = config.getString(As400OffsetContext.RECEIVER_LIBRARY);
        final String offset = config.getString(As400OffsetContext.EVENT_SEQUENCE);
        final Boolean processed = config.getBoolean(As400OffsetContext.PROCESSED);
        final Long configTime = config.getLong(As400OffsetContext.EVENT_TIME);
        final Instant time = (configTime == null) ? Instant.ofEpochSecond(0) : Instant.ofEpochSecond(configTime);
        return new JournalProcessedPosition(offset, receiver, lib, time, (processed == null) ? false : processed);
    }

    private static class SystemTablesPredicate implements TableFilter {

        @Override
        public boolean isIncluded(TableId t) {
            return !(t.schema().toLowerCase().equals("QSYS2") || t.schema().toLowerCase().equals("QSYS")); // TODO
        }
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }

    @Override
    protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
        return new As400SourceInfoStructMaker(Module.name(), Module.version(), this);
    }

    public static Field.Set ALL_FIELDS = Field.setOf(JdbcConfiguration.HOSTNAME, USER, PASSWORD, SCHEMA, BUFFER_SIZE,
            RelationalDatabaseConnectorConfig.SNAPSHOT_SELECT_STATEMENT_OVERRIDES_BY_TABLE, SOCKET_TIMEOUT,
            MAX_SERVER_SIDE_ENTRIES, TOPIC_NAMING_STRATEGY, FROM_CCSID, TO_CCSID, SECURE, JOURNAL_TRUSTSTORE, JOURNAL_TRUSTSTORE_PASSWORD,
            DIAGNOSTICS_FOLDER, TRIM_NON_XML_CHARSEQUENCE_FIELD_MODE, JOURNAL_CACHE_ADDITIONAL_DELAY);

    public static ConfigDef configDef() {
        final ConfigDef c = RelationalDatabaseConnectorConfig.CONFIG_DEFINITION.edit()
                .name("ibmi")
                .group(Field.Group.CONNECTION,
                        HOSTNAME, USER, PASSWORD, SCHEMA, BUFFER_SIZE,
                        SOCKET_TIMEOUT, FROM_CCSID, TO_CCSID, SECURE, JOURNAL_TRUSTSTORE, JOURNAL_TRUSTSTORE_PASSWORD,
                        DIAGNOSTICS_FOLDER, TRIM_NON_XML_CHARSEQUENCE_FIELD_MODE, JOURNAL_CACHE_ADDITIONAL_DELAY)
                .group(Field.Group.CONNECTOR_SNAPSHOT,
                        SNAPSHOT_MODE)
                .group(Field.Group.CONNECTOR,
                        SCHEMA_NAME_ADJUSTMENT_MODE,
                        As400OffsetContext.EVENT_SEQUENCE_FIELD,
                        As400OffsetContext.RECEIVER_FIELD,
                        As400OffsetContext.RECEIVER_LIBRARY_FIELD,
                        As400OffsetContext.PROCESSED_FIELD)
                .create().configDef();
        return c;
    }

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode")
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The criteria for running a snapshot upon startup of the connector. "
                    + "Select one of the following snapshot options: "
                    + "'always': The connector runs a snapshot every time that it starts. After the snapshot completes, the connector begins to stream changes from the transaction log.; "
                    + "'initial' (default): If the connector does not detect any offsets for the logical server name, it runs a snapshot that captures the current full state of the configured tables. After the snapshot completes, the connector begins to stream changes from the transaction log. "
                    + "'initial_only': The connector performs a snapshot as it does for the 'initial' option, but after the connector completes the snapshot, it stops, and does not stream changes from the transaction log.; "
                    + "'never': The connector does not run a snapshot. Upon first startup, the connector immediately begins reading from the beginning of the transaction log. "
                    + "'exported': This option is deprecated; use 'initial' instead.; "
                    + "'custom': The connector loads a custom class  to specify how the connector performs snapshots. For more information, see Custom snapshotter SPI in the PostgreSQL connector documentation.");

    /**
     * The set of predefined Snapshotter options or aliases.
     */
    public enum SnapshotMode implements EnumeratedValue {

        /**
         * Always perform a snapshot when starting.
         */
        ALWAYS("always"),

        /**
         * Perform a snapshot only upon initial startup of a connector.
         */
        INITIAL("initial"),

        /**
         * Never perform a snapshot and only receive logical changes.
         */
        NO_DATA("no_data"),

        /**
         * Perform a snapshot and then stop before attempting to receive any logical changes.
         */
        INITIAL_ONLY("initial_only"),

        /**
         * Perform a snapshot when it is needed.
         */
        WHEN_NEEDED("when_needed"),

        /**
         * Allows control over snapshots by setting connectors properties prefixed with 'snapshot.mode.configuration.based'.
         */
        CONFIGURATION_BASED("configuration_based"),

        /**
         * Inject a custom snapshotter, which allows for more control over snapshots.
         */
        CUSTOM("custom");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;

        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SnapshotMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (SnapshotMode option : SnapshotMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotMode parse(String value, String defaultValue) {
            SnapshotMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    @Override
    // used by the snapshot to limit the additional tables for a change in configuration
    public RelationalTableFilters getTableFilters() {
        if (tableFilters == null) {
            return super.getTableFilters();
        }
        return tableFilters;
    }

    @Override
    public JdbcConfiguration getJdbcConfig() {
        JdbcConfiguration dbConfig = super.getJdbcConfig();
        JdbcConfiguration.Builder dbFromConfig = JdbcConfiguration.create();
        dbFromConfig.with("secure", Boolean.toString(isSecure()));
        int fromCcsid = getFromCcsid();
        if (fromCcsid != -1) {
            dbFromConfig.with("from.ccsid", Integer.toString(fromCcsid));
        }
        int toCcsid = getToCcsid();
        if (toCcsid != -1) {
            dbFromConfig.with("to.ccsid", Integer.toString(toCcsid));
        }

        Configuration driverConfig = this.config.subset(CommonConnectorConfig.DRIVER_CONFIG_PREFIX, true);
        return JdbcConfiguration.adapt(dbConfig.merge(dbFromConfig.build()).merge(driverConfig));
    }

    public CharSequenceTrimMode getCharSequenceTrimMode() {
        return charSequenceTrimMode;
    }

    @Override
    public TemporalPrecisionMode getTemporalPrecisionMode() {
        TemporalPrecisionMode tpm = super.getTemporalPrecisionMode();
        return (tpm == null) ? TemporalPrecisionMode.ADAPTIVE : tpm;
    }

    /**
     * The set of predefined ways of trimming charsequence fields.
     */
    public enum CharSequenceTrimMode implements EnumeratedValue {

        /**
         * Do not trim CharSequence columns.
         */
        NONE("none"),

        /**
         * Trim only leading whitespace.
         */
        LEADING("leading"),

        /**
         * Trim only trailing whitespace
         */
        TRAILING("trailing"),

        /**
         * Trim both leading and trailing whitespace
         */
        BOTH("both");

        private final String value;

        CharSequenceTrimMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static CharSequenceTrimMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (final CharSequenceTrimMode option : CharSequenceTrimMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            throw new IllegalArgumentException("Value for CharSequenceTrim Mode of: \"" + value + "\" is not valid.");
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value        the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null
         *         default is invalid
         */
        public static CharSequenceTrimMode parse(String value, String defaultValue) {
            CharSequenceTrimMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }

        public String strip(String fixed) {
            return switch (this) {
                case NONE -> fixed;
                case LEADING -> fixed.stripLeading();
                case TRAILING -> fixed.stripTrailing();
                case BOTH -> fixed.trim();
            };
        }
    }
}

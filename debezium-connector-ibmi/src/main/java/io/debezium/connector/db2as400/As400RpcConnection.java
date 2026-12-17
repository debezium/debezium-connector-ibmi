/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2as400;

import java.io.File;
import java.io.IOException;
import java.math.BigInteger;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.sql.SQLNonTransientConnectionException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.ibm.as400.access.AS400;
import com.ibm.as400.access.SecureAS400;
import com.ibm.as400.access.SocketProperties;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.db2as400.metrics.As400StreamingChangeEventSourceMetrics;
import io.debezium.ibmi.db2.journal.retrieve.Connect;
import io.debezium.ibmi.db2.journal.retrieve.FileFilter;
import io.debezium.ibmi.db2.journal.retrieve.JournalInfo;
import io.debezium.ibmi.db2.journal.retrieve.JournalInfoRetrieval;
import io.debezium.ibmi.db2.journal.retrieve.JournalPosition;
import io.debezium.ibmi.db2.journal.retrieve.JournalProcessedPosition;
import io.debezium.ibmi.db2.journal.retrieve.RetrievalState;
import io.debezium.ibmi.db2.journal.retrieve.RetrieveConfig;
import io.debezium.ibmi.db2.journal.retrieve.RetrieveConfigBuilder;
import io.debezium.ibmi.db2.journal.retrieve.RetrieveJournal;
import io.debezium.ibmi.db2.journal.retrieve.exception.LostJournalException;
import io.debezium.ibmi.db2.journal.retrieve.rjne0200.EntryHeader;
import io.debezium.ibmi.db2.journal.retrieve.rnrn0200.DetailedJournalReceiver;
import io.debezium.ibmi.db2.journal.retrieve.rnrn0200.JournalReceiverInfo;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;

public class As400RpcConnection implements AutoCloseable, Connect<AS400, IOException> {
    private static Logger log = LoggerFactory.getLogger(As400RpcConnection.class);
    private final As400StreamingChangeEventSourceMetrics streamingMetrics;

    private final As400ConnectorConfig config;
    private JournalInfo journalInfo;
    private RetrieveJournal retrieveJournal;
    private AS400 as400;
    private static SocketProperties socketProperties = new SocketProperties();
    private final LogLimmiting periodic = new LogLimmiting(5 * 60 * 1000l);
    private final JournalInfoRetrieval journalInfoRetrieval;

    private final boolean isSecure;

    public As400RpcConnection(As400ConnectorConfig config, As400StreamingChangeEventSourceMetrics streamingMetrics, List<FileFilter> includes, long cacheWait) {
        this(config, streamingMetrics, new JournalInfoRetrieval(cacheWait, config.cacheAdditionalDelay(), config.getPollInterval().toMillis()), null);
        try {
            System.setProperty("com.ibm.as400.access.AS400.guiAvailable", "False");
            journalInfo = journalInfoRetrieval.getJournal(connection(), config.getSchema(), includes);

            final RetrieveConfig rconfig = new RetrieveConfigBuilder().withAs400(this)
                    .withJournalBufferSize(config.getJournalBufferSize())
                    .withJournalInfo(journalInfo)
                    .withMaxServerSideEntries(config.getMaxServerSideEntries())
                    .withServerFiltering(true)
                    .withIncludeFiles(includes).withDumpFolder(config.diagnosticsFolder())
                    .build();
            retrieveJournal = new RetrieveJournal(rconfig, journalInfoRetrieval);
        }
        catch (final IOException e) {
            log.error("Failed to fetch library", e);
        }
    }

    As400RpcConnection(As400ConnectorConfig config, As400StreamingChangeEventSourceMetrics streamingMetrics,
                       JournalInfoRetrieval journalInfoRetrieval, RetrieveJournal retrieveJournal) {
        this.config = config;
        this.isSecure = config.getJdbcConfig().getBoolean("secure", config.isSecure());
        this.streamingMetrics = streamingMetrics;
        this.journalInfoRetrieval = journalInfoRetrieval;
        this.retrieveJournal = retrieveJournal;
    }

    @Override
    public void close() {
        try {
            if (as400 != null) {
                log.info("Disconnecting");
                retrieveJournal.cancelJob();
                this.as400.disconnectAllServices();
            }
        }
        catch (final Exception e) {
            log.debug("Problem closing connection", e);
        }

        this.as400 = null;
    }

    public boolean isValid() {
        return (as400 != null && as400.isConnectionAlive(AS400.COMMAND));

    }

    public boolean validateLogPosition(Partition partition, OffsetContext offsetContext, CommonConnectorConfig config) {
        try {
            if (offsetContext instanceof As400OffsetContext offset) {
                if (offset.isPositionSet()) {
                    JournalReceiverInfo receiver = new JournalReceiverInfo(offset.getPosition().getReceiver(), null, null, Optional.empty());

                    DetailedJournalReceiver dr = journalInfoRetrieval.getReceiverDetails(as400, receiver);
                    return dr != null;
                }
            }
        }
        catch (Exception e) {
            log.warn("unable to find journal poisition {}", offsetContext, e);
        }
        return false;
    }

    @Override
    public AS400 connection() throws IOException {
        if (as400 == null || !as400.isConnectionAlive(AS400.COMMAND)) {
            log.info("create new as400 connection");
            try {
                // need to both create a new object and connect
                close();
                if (isSecure) {
                    SecureAS400 secureAs400 = new SecureAS400(config.getHostname(), config.getUser(),
                            config.getPassword().toCharArray());
                    configureTrustStore(secureAs400, config);
                    this.as400 = secureAs400;
                }
                else {
                    this.as400 = new AS400(config.getHostname(), config.getUser(), config.getPassword().toCharArray());
                }
                socketProperties.setSoTimeout(config.getSocketTimeout());
                as400.setSocketProperties(socketProperties);
                as400.connectService(AS400.COMMAND);
            }
            catch (final Exception e) {
                log.error("Failed to reconnect", e);
                throw new IOException("Failed to reconnect", e);
            }
        }
        return as400;
    }

    static void configureTrustStore(SecureAS400 as400, As400ConnectorConfig config) throws IOException, GeneralSecurityException {
        String path = config.getJournalTruststore();
        String password = config.getJournalTruststorePassword();
        if (path == null && password == null) {
            return;
        }
        if (path == null || path.isBlank() || password == null) {
            throw new IllegalArgumentException("Both journal.ssl.truststore.location and journal.ssl.truststore.password must be configured");
        }

        char[] passwordChars = password.toCharArray();
        try {
            KeyStore trustStore = KeyStore.getInstance(new File(path), passwordChars);
            TrustManagerFactory trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagers.init(trustStore);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trustManagers.getTrustManagers(), null);
            as400.setSSLSocketFactory(context.getSocketFactory());
        }
        finally {
            Arrays.fill(passwordChars, '\0');
        }
    }

    public JournalPosition getCurrentPosition() throws RpcException {
        try {
            final JournalPosition position = journalInfoRetrieval.getCurrentPosition(connection(), journalInfo);

            return new JournalPosition(position);
        }
        catch (final Exception e) {
            throw new RpcException("Failed to find offset", e);
        }
    }

    public RetrievalState getJournalEntries(ChangeEventSourceContext context, As400OffsetContext offsetCtx, BlockingReceiverConsumer consumer, WatchDog watchDog)
            throws Exception {
        final JournalProcessedPosition position = offsetCtx.getPosition();
        try {

            RetrievalState state = retrieveJournal.retrieveJournal(position);

            logOffsets(position, state);

            watchDog.alive();

            if (state.hasData()) {
                while (retrieveJournal.nextEntry() && context.isRunning()) {
                    watchDog.alive();
                    final EntryHeader eheader = retrieveJournal.getEntryHeader();
                    final BigInteger processingOffset = eheader.getSequenceNumber();

                    consumer.accept(processingOffset, retrieveJournal, eheader);
                    // while processing journal entries getPosistion is the current position
                    position.setPosition(retrieveJournal.getPosition());
                }

                // note that getPosition returns the current position or the next continuation offset after the current block
                offsetCtx.setPosition(retrieveJournal.getPosition());

            }
            return state;
        }
        catch (LostJournalException e) {
            // this is bad, we've probably lost data
            final List<DetailedJournalReceiver> receivers = journalInfoRetrieval.getReceivers(connection(), journalInfo);
            log.error("Failed to fetch journal entries '{}', resetting journal to blank",
                    Map.of("position", position,
                            "receivers", receivers));
            offsetCtx.setPosition(new JournalProcessedPosition());
        }

        return RetrievalState.NotCalled;
    }

    private void logOffsets(JournalProcessedPosition position, RetrievalState state) throws IOException, Exception {
        if (periodic.shouldLogRateLimted("offsets")) {
            final JournalPosition currentReceiver = getCurrentPosition();
            final BigInteger behind = currentReceiver.getOffset().subtract(position.getOffset());
            streamingMetrics.setJournalOffset(currentReceiver.getOffset());
            streamingMetrics.setJournalBehind(behind);
            streamingMetrics.setLastProcessedMs(position.getTimeOfLastProcessed().toEpochMilli());
            log.info("Current position diagnostics last call {}, header {}, behind {}, currentReceiver", state, retrieveJournal.getFirstHeader(), behind,
                    currentReceiver);
        }
    }

    public interface BlockingReceiverConsumer {
        void accept(BigInteger offset, RetrieveJournal r, EntryHeader eheader) throws RpcException, InterruptedException, IOException, SQLNonTransientConnectionException;
    }

    public interface BlockingNoDataConsumer {
        void accept() throws InterruptedException;
    }

    public static class RpcException extends Exception {
        public RpcException(String message, Throwable cause) {
            super(message, cause);
        }

        public RpcException(String message) {
            super(message);
        }
    }

    private static class LogLimmiting {
        private final Map<String, Long> lastLogged = new HashMap<>();
        private final long rate;

        LogLimmiting(long rate) {
            this.rate = rate;
        }

        public boolean shouldLogRateLimted(String type) {
            if (lastLogged.containsKey(type)) {
                if (System.currentTimeMillis() > rate + lastLogged.get(type)) {
                    lastLogged.put(type, System.currentTimeMillis());
                    return true;
                }
            }
            else {
                lastLogged.put(type, System.currentTimeMillis());
                return true;
            }
            return false;
        }
    }
}

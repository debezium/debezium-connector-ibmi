/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2as400;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import org.apache.kafka.common.config.ConfigDef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import com.ibm.as400.access.SecureAS400;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;

public class As400RpcConnectionTest {
    @TempDir
    Path tempDir;

    private As400ConnectorConfig config(String path, String password) {
        Configuration.Builder builder = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with(As400ConnectorConfig.DATABASE_NAME, "test");
        if (path != null) {
            builder.with(As400ConnectorConfig.JOURNAL_TRUSTSTORE, path);
        }
        if (password != null) {
            builder.with(As400ConnectorConfig.JOURNAL_TRUSTSTORE_PASSWORD, password);
        }
        return new As400ConnectorConfig(builder.build());
    }

    private Path createTrustStore() throws Exception {
        Path path = tempDir.resolve("truststore.jks");
        KeyStore trustStore = KeyStore.getInstance("JKS");
        trustStore.load(null, null);
        try (OutputStream out = Files.newOutputStream(path)) {
            trustStore.store(out, "test-password".toCharArray());
        }
        return path;
    }

    @Test
    public void usesConfiguredJournalTrustStoreForJournalConnection() throws Exception {
        SecureAS400 as400 = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(as400, config(createTrustStore().toString(), "test-password"));
        verify(as400).setSSLSocketFactory(any(SSLSocketFactory.class));
    }

    @Test
    public void retainsDefaultTrustWhenNoTrustStoreIsConfigured() throws Exception {
        SecureAS400 as400 = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(as400, config(null, null));
        verify(as400, never()).setSSLSocketFactory(any(SSLSocketFactory.class));
    }

    @Test
    public void jdbcTrustStoreDoesNotChangeJournalDefaultTrust() throws Exception {
        Configuration configuration = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with(As400ConnectorConfig.DATABASE_NAME, "test")
                .with("driver.tls truststore", createTrustStore().toString())
                .with("driver.tls truststore password", "test-password")
                .build();
        SecureAS400 as400 = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(as400, new As400ConnectorConfig(configuration));
        verify(as400, never()).setSSLSocketFactory(any(SSLSocketFactory.class));
    }

    @Test
    public void journalTrustStoreIsIndependentOfJdbcTrustStore() throws Exception {
        Configuration configuration = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with(As400ConnectorConfig.DATABASE_NAME, "test")
                .with("driver.tls truststore", tempDir.resolve("other.jks").toString())
                .with("driver.tls truststore password", "other-password")
                .with(As400ConnectorConfig.JOURNAL_TRUSTSTORE, createTrustStore().toString())
                .with(As400ConnectorConfig.JOURNAL_TRUSTSTORE_PASSWORD, "test-password")
                .build();
        SecureAS400 as400 = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(as400, new As400ConnectorConfig(configuration));
        verify(as400).setSSLSocketFactory(any(SSLSocketFactory.class));
    }

    @Test
    public void journalPasswordIsRegisteredAsSensitive() {
        assertThat(As400ConnectorConfig.configDef().configKeys()
                .get(As400ConnectorConfig.JOURNAL_TRUSTSTORE_PASSWORD.name()).type)
                .isEqualTo(ConfigDef.Type.PASSWORD);
    }

    @Test
    public void rejectsIncompleteOrInvalidTrustStoreConfiguration() throws Exception {
        SecureAS400 as400 = mock(SecureAS400.class);
        Path trustStore = createTrustStore();

        assertThatThrownBy(() -> As400RpcConnection.configureTrustStore(as400, config(trustStore.toString(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> As400RpcConnection.configureTrustStore(as400, config(null, "test-password")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> As400RpcConnection.configureTrustStore(as400, config(trustStore.toString(), "incorrect")))
                .isInstanceOf(java.io.IOException.class);
        verify(as400, never()).setSSLSocketFactory(any(SSLSocketFactory.class));
    }

    @Test
    public void journalTlsAcceptsOnlyTheConfiguredCertificate() throws Exception {
        Path serverStorePath = tempDir.resolve("server.p12");
        generateCertificate(serverStorePath);
        KeyStore serverStore = KeyStore.getInstance(serverStorePath.toFile(), "test-password".toCharArray());
        KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(serverStore, "test-password".toCharArray());
        SSLContext serverContext = SSLContext.getInstance("TLS");
        serverContext.init(keyManagers.getKeyManagers(), null, null);

        Path trustedPath = tempDir.resolve("trusted.jks");
        KeyStore trustedStore = KeyStore.getInstance("JKS");
        trustedStore.load(null, null);
        trustedStore.setCertificateEntry("server", serverStore.getCertificate("server"));
        try (OutputStream out = Files.newOutputStream(trustedPath)) {
            trustedStore.store(out, "test-password".toCharArray());
        }

        SecureAS400 as400 = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(as400, config(trustedPath.toString(), "test-password"));
        ArgumentCaptor<SSLSocketFactory> factory = ArgumentCaptor.forClass(SSLSocketFactory.class);
        verify(as400).setSSLSocketFactory(factory.capture());
        assertThat(handshake(serverContext, factory.getValue())).isTrue();

        Path otherStorePath = tempDir.resolve("other.p12");
        generateCertificate(otherStorePath);
        KeyStore otherStore = KeyStore.getInstance(otherStorePath.toFile(), "test-password".toCharArray());
        trustedStore.setCertificateEntry("server", otherStore.getCertificate("server"));
        try (OutputStream out = Files.newOutputStream(trustedPath)) {
            trustedStore.store(out, "test-password".toCharArray());
        }
        SecureAS400 untrusted = mock(SecureAS400.class);
        As400RpcConnection.configureTrustStore(untrusted, config(trustedPath.toString(), "test-password"));
        verify(untrusted).setSSLSocketFactory(factory.capture());
        assertThat(handshake(serverContext, factory.getValue())).isFalse();
    }

    private void generateCertificate(Path serverStorePath) throws Exception {
        Process keytool = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "server", "-dname", "CN=localhost",
                "-keyalg", "RSA", "-storetype", "PKCS12", "-validity", "1",
                "-keystore", serverStorePath.toString(), "-storepass", "test-password",
                "-keypass", "test-password", "-noprompt")
                .redirectErrorStream(true).start();
        if (!keytool.waitFor(30, TimeUnit.SECONDS)) {
            keytool.destroyForcibly();
            keytool.waitFor();
            throw new IllegalStateException("keytool timed out");
        }
        assertThat(keytool.exitValue()).isZero();
    }

    private boolean handshake(SSLContext serverContext, SSLSocketFactory clientFactory) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (SSLServerSocket server = (SSLServerSocket) serverContext.getServerSocketFactory()
                .createServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(10000);
            Future<IOException> serverResult = executor.submit(() -> {
                try (SSLSocket socket = (SSLSocket) server.accept()) {
                    socket.setSoTimeout(10000);
                    socket.startHandshake();
                    return null;
                }
                catch (IOException e) {
                    return e;
                }
            });
            boolean trusted;
            try (SSLSocket socket = (SSLSocket) clientFactory.createSocket(InetAddress.getLoopbackAddress(), server.getLocalPort())) {
                socket.setSoTimeout(10000);
                socket.startHandshake();
                trusted = true;
            }
            catch (SSLException e) {
                assertThat(e).hasCauseInstanceOf(CertificateException.class);
                trusted = false;
            }
            IOException serverError = serverResult.get(15, TimeUnit.SECONDS);
            if (trusted) {
                assertThat(serverError).isNull();
            }
            return trusted;
        }
        finally {
            executor.shutdownNow();
        }
    }
}

/*
 * Copyright (c) 2012-2026 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 * The Eclipse Public License is available at
 * http://www.eclipse.org/legal/epl-v10.html
 *
 * The Apache License v2.0 is available at
 * http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */

package io.moquette.integration;

import io.moquette.broker.Server;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import org.awaitility.Awaitility;
import org.awaitility.Durations;
import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * A persisted subscription of a clean=false session must be re-authorized against the ACL loaded at
 * broker restart (GHSA-qrfh-2639-g8w2): if the user lost read access, no message must be delivered.
 */
public class PersistedSubscriptionAclRevocationAcrossRestartTest {

    private static final String TOPIC = "secret/matrix/test";
    private static final String ALICE = "alice";
    private static final String ALICE_PWD = "alice-pwd";
    private static final String BOB = "bob";
    private static final String BOB_PWD = "bob-pwd";
    private static final String BROKER_URL = "tcp://localhost:1883";

    @TempDir
    Path tempFolder;

    private Server server;
    private IMqttClient alice;
    private IMqttClient bob;

    @BeforeAll
    public static void beforeTests() {
        Awaitility.setDefaultTimeout(Durations.TWO_SECONDS);
    }

    @AfterEach
    public void tearDown() throws Exception {
        IntegrationUtils.disconnectClient(alice);
        IntegrationUtils.disconnectClient(bob);
        if (server != null) {
            server.stopServer();
        }
    }

    @Test
    public void persistedSubscriptionIsNotServedAfterRestartIfReadAccessRevoked() throws Exception {
        String dbPath = IntegrationUtils.tempH2Path(tempFolder);
        Path passwordFile = IntegrationUtils.writePasswordFile(tempFolder.resolve("password_file.conf"),
            Map.of(ALICE, ALICE_PWD, BOB, BOB_PWD));
        Path aclFile = tempFolder.resolve("acl.conf");

        // 1. both can readwrite the topic
        IntegrationUtils.writeAclFile(aclFile,
            "user " + ALICE, "topic readwrite " + TOPIC,
            "user " + BOB, "topic readwrite " + TOPIC);
        startServer(dbPath, passwordFile, aclFile);

        // 2. bob subscribes with a persistent session, then disconnects
        bob = connect(BOB, BOB_PWD, null);
        bob.subscribe(TOPIC, 1);
        bob.disconnect();

        // 3. restart with bob's read access revoked
        server.stopServer();
        IntegrationUtils.writeAclFile(aclFile,
            "user " + ALICE, "topic readwrite " + TOPIC,
            "user " + BOB, "topic readwrite public/#");
        startServer(dbPath, passwordFile, aclFile);

        // 4. bob reconnects with same clientId and clean=false
        MessageCollector collector = new MessageCollector();
        bob = connect(BOB, BOB_PWD, collector);

        // 5. alice publishes
        alice = connect(ALICE, ALICE_PWD, null);
        alice.publish(TOPIC, "after".getBytes(UTF_8), 1, false);

        // 6. bob lost read access, he must not receive the message
        Awaitility.await("message must NOT be delivered to a subscription whose read ACL was revoked")
            .during(Durations.ONE_SECOND)
            .atMost(Durations.TWO_SECONDS.plus(Durations.ONE_SECOND))
            .until(() -> !collector.isMessageReceived());
    }

    private void startServer(String dbPath, Path passwordFile, Path aclFile) throws IOException {
        Properties props = IntegrationUtils.prepareTestProperties(dbPath);
        props.put(IConfig.ALLOW_ANONYMOUS_PROPERTY_NAME, "false");
        props.put(IConfig.PASSWORD_FILE_PROPERTY_NAME, passwordFile.toAbsolutePath().toString());
        props.put(IConfig.ACL_FILE_PROPERTY_NAME, aclFile.toAbsolutePath().toString());
        server = new Server();
        server.startServer(new MemoryConfig(props));
    }

    private static IMqttClient connect(String user, String password, MessageCollector callback) throws Exception {
        IMqttClient client = new MqttClient(BROKER_URL, user, new MemoryPersistence());
        if (callback != null) {
            client.setCallback(callback);
        }
        MqttConnectOptions options = new MqttConnectOptions();
        options.setUserName(user);
        options.setPassword(password.toCharArray());
        options.setCleanSession(user.equals(ALICE));
        client.connect(options);
        return client;
    }
}

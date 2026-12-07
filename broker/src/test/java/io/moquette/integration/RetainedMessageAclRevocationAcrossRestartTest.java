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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A retained message published by a client that was authorized to write must not be delivered to new
 * subscribers once, after a broker restart, the ACL no longer grants that client write access on the topic.
 *
 * Scenario (see the "Retained message survives publisher ACL revocation across restart" advisory):
 * <ol>
 *   <li>alice has readwrite on secret/retained/test and publishes a retained message</li>
 *   <li>broker is stopped, the ACL is changed so alice only has read on the topic</li>
 *   <li>broker restarts, alice reconnects</li>
 *   <li>bob connects and subscribes to the topic: he must not receive the retained message</li>
 * </ol>
 */
public class RetainedMessageAclRevocationAcrossRestartTest {

    private static final Logger LOG = LoggerFactory.getLogger(RetainedMessageAclRevocationAcrossRestartTest.class);

    private static final String TOPIC = "secret/retained/test";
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
    public void retainedMessageIsNotDeliveredAfterRestartIfPublisherLostWriteAccess() throws Exception {
        LOG.info("*** retainedMessageIsNotDeliveredAfterRestartIfPublisherLostWriteAccess ***");
        String dbPath = IntegrationUtils.tempH2Path(tempFolder);
        Path passwordFile = IntegrationUtils.writePasswordFile(tempFolder.resolve("password_file.conf"),
            Map.of(ALICE, ALICE_PWD, BOB, BOB_PWD));
        Path aclFile = tempFolder.resolve("acl.conf");

        // 1. alice can readwrite the topic, bob can read it
        writeAcl(aclFile, "readwrite");
        startServer(dbPath, passwordFile, aclFile);

        // 2. alice publishes a retained message
        alice = connect(ALICE, ALICE_PWD);
        alice.publish(TOPIC, "top secret".getBytes(UTF_8), 1, true);
        alice.disconnect();

        // sanity check: while alice still has write access, bob receives the retained message
        MessageCollector authorizedCollector = new MessageCollector();
        bob = connect(BOB, BOB_PWD);
        bob.setCallback(authorizedCollector);
        bob.subscribe(TOPIC, 1);
        Awaitility.await("retained message must be delivered while the publisher can write")
            .until(authorizedCollector::isMessageReceived);
        bob.disconnect();

        // 3. stop the broker and downgrade alice to read only
        server.stopServer();
        writeAcl(aclFile, "read");
        startServer(dbPath, passwordFile, aclFile);

        // 4. alice reconnects
        alice = connect(ALICE, ALICE_PWD);
        assertTrue(alice.isConnected());

        // 5. bob connects and subscribes
        MessageCollector collector = new MessageCollector();
        bob = connect(BOB, BOB_PWD);
        bob.setCallback(collector);
        bob.subscribe(TOPIC, 1);

        // 6. the retained message must not be delivered, alice can no more write to the topic
        Awaitility.await("retained message must NOT be delivered once the publisher lost write access")
            .during(Durations.ONE_SECOND)
            .atMost(Durations.TWO_SECONDS)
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

    private static IMqttClient connect(String user, String password) throws Exception {
        IMqttClient client = new MqttClient(BROKER_URL, user, new MemoryPersistence());
        MqttConnectOptions options = new MqttConnectOptions();
        options.setUserName(user);
        options.setPassword(password.toCharArray());
        options.setCleanSession(true);
        client.connect(options);
        return client;
    }

    private static void writeAcl(Path aclFile, String aliceAccess) throws IOException {
        IntegrationUtils.writeAclFile(aclFile,
            "user " + ALICE,
            "topic " + aliceAccess + " " + TOPIC,
            "user " + BOB,
            "topic read " + TOPIC);
    }
}

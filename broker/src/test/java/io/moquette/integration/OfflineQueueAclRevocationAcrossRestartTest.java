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

import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.integration.mqtt5.AbstractServerIntegrationTest;
import io.moquette.testclient.Client;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

import static io.moquette.integration.mqtt5.TestUtils.assertConnectionAccepted;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reproduces GHSA-q52c-fj9r-q885: a message enqueued for an offline clean=false subscriber, after the broker restarted
 * with the subscriber's read ACL revoked, must not be replayed when the subscriber reconnects.
 */
public class OfflineQueueAclRevocationAcrossRestartTest extends AbstractServerIntegrationTest {

    private static final String TOPIC = "secret/qsub/test";
    private static final String ALICE = "alice";
    private static final String ALICE_PWD = "alice-pwd";
    private static final String BOB = "bob";
    private static final String BOB_PWD = "bob-pwd";

    @TempDir
    Path securityFolder;

    private Path passwordFile;
    private Path aclFile;

    @Override
    public String clientName() {
        return BOB;
    }

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        passwordFile = IntegrationUtils.writePasswordFile(securityFolder.resolve("password_file.conf"),
            Map.of(ALICE, ALICE_PWD, BOB, BOB_PWD));
        aclFile = securityFolder.resolve("acl.conf");
        // both can readwrite the topic
        IntegrationUtils.writeAclFile(aclFile,
            "user " + ALICE, "topic readwrite " + TOPIC,
            "user " + BOB, "topic readwrite " + TOPIC);
        super.setUp();
    }

    @Override
    protected void startServer(String dbPath) throws IOException {
        Properties props = IntegrationUtils.prepareTestProperties(dbPath);
        props.put(IConfig.ALLOW_ANONYMOUS_PROPERTY_NAME, "false");
        props.put(IConfig.PASSWORD_FILE_PROPERTY_NAME, passwordFile.toAbsolutePath().toString());
        props.put(IConfig.ACL_FILE_PROPERTY_NAME, aclFile.toAbsolutePath().toString());
        startServer(new MemoryConfig(props));
    }

    @Test
    public void offlineQueueIsNotReplayedAfterRestartIfReadAccessRevoked() throws Exception {
        // 1. bob subscribes with a persistent session, then disconnects
        connectBob(lowLevelClient);
        assertSubscribeGranted(lowLevelClient.subscribe(TOPIC, MqttQoS.AT_LEAST_ONCE));
        lowLevelClient.disconnect();
        lowLevelClient.shutdownConnection();

        // 2. restart with bob's read access revoked
        stopServer();
        IntegrationUtils.writeAclFile(aclFile,
            "user " + ALICE, "topic readwrite " + TOPIC,
            "user " + BOB, "topic readwrite public/#");
        startServer(dbPath);

        // 3. alice publishes while bob is offline, so the message lands in bob's session queue
        publishAsAlice("canary");

        // 4. bob reconnects with same clientId and clean=false
        lowLevelClient = new Client("localhost").clientId(BOB);
        MqttConnAckMessage connAck = connectBob(lowLevelClient);
        assertTrue(connAck.variableHeader().isSessionPresent(), "Session must be present on reconnection");

        // 5. bob lost read access, the queued message must not be delivered
        MqttMessage received = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNull(received, "Queued message must NOT be delivered to a subscriber whose read ACL was revoked");

        // 6. control: a fresh subscription is denied
        MqttMessage subAck = lowLevelClient.subscribeWithError(TOPIC, MqttQoS.AT_LEAST_ONCE);
        assertEquals(MqttMessageType.SUBACK, subAck.fixedHeader().messageType());
        assertSubscribeDenied((MqttSubAckMessage) subAck);
    }

    private static MqttConnAckMessage connectBob(Client client) throws InterruptedException {
        MqttConnectMessage connect = MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId(BOB)
            .username(BOB)
            .password(BOB_PWD.getBytes(UTF_8))
            .cleanSession(false)
            .keepAlive(60)
            .build();
        client.sendMessage(connect);
        MqttMessage msg = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(msg, "CONNACK must be received");
        assertEquals(MqttMessageType.CONNACK, msg.fixedHeader().messageType());
        MqttConnAckMessage connAck = (MqttConnAckMessage) msg;
        assertConnectionAccepted(connAck, "Connection must be accepted");
        return connAck;
    }

    private static void publishAsAlice(String payload) {
        Mqtt3BlockingClient alice = MqttClient.builder()
            .useMqttVersion3()
            .identifier(ALICE)
            .serverHost("localhost")
            .serverPort(1883)
            .buildBlocking();
        alice.connectWith()
            .simpleAuth()
                .username(ALICE)
                .password(ALICE_PWD.getBytes(UTF_8))
                .applySimpleAuth()
            .send();
        alice.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE).payload(payload.getBytes(UTF_8)).send();
        alice.disconnect();
    }

    private static void assertSubscribeGranted(MqttSubAckMessage subAck) {
        assertEquals(MqttQoS.AT_LEAST_ONCE.value(), subAck.payload().grantedQoSLevels().get(0));
    }

    private static void assertSubscribeDenied(MqttSubAckMessage subAck) {
        assertEquals(0x80, subAck.payload().grantedQoSLevels().get(0), "A fresh subscription must be rejected");
    }
}

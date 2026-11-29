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
package io.moquette.integration.mqtt5;

import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish;
import io.moquette.testclient.Client;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static io.moquette.integration.mqtt5.TestUtils.assertConnectionAccepted;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A CONNECT with the client id of a connected client takes over its session: the existing MQTT5 client is sent
 * DISCONNECT with reason Session taken over [MQTT-3.1.4-3], and its will is published (the next sentence of MQTT5
 * 3.1.4; in MQTT3 the existing connection is closed [MQTT-3.1.4-2] and 3.1.1 [MQTT-3.1.2-8] requires the will),
 * once and before anything the new connection publishes. A delayed will is dropped, whether the session ends at the
 * takeover or is resumed: a new connection for the client id came before its delay elapsed [MQTT-3.1.2-8].
 */
public class SessionTakeoverWillTest extends AbstractServerIntegrationTest {

    private static final String CLIENT_ID = "taken_over_client";
    private static final String WILL_TOPIC = "status/taken_over_client";
    private static final int NO_DELAY = 0;
    private static final int PERSISTENT = 3600;
    private static final int ENDS_WITH_CONNECTION = 0;

    @Override
    public String clientName() {
        return CLIENT_ID;
    }

    @Test
    public void givenConnectedClientWithWillWhenItsSessionIsTakenOverThenItIsToldAndTheWillIsPublishedOnce()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, true, ENDS_WITH_CONNECTION, NO_DELAY);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                connectWithWill(newConnection, MqttVersion.MQTT_5, true, ENDS_WITH_CONNECTION, NO_DELAY);

                MqttMessage disconnect = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
                assertNotNull(disconnect, "The taken over client must receive a DISCONNECT");
                assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
                assertEquals(MqttReasonCodes.Disconnect.SESSION_TAKEN_OVER.byteValue(),
                    ((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader()).reasonCode());

                Optional<Mqtt5Publish> will = publishes.receive(2, TimeUnit.SECONDS);
                assertTrue(will.isPresent(), "The will of the taken over client must be published");
                verifyPayloadInUTF8(will.get(), "Goodbye");
                assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(),
                    "The close of the taken over connection must not publish the will again");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenConnectedMqtt3ClientWithPersistentSessionWhenItIsTakenOverThenTheWillIsPublishedOnce()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        connectWithWill(lowLevelClient, MqttVersion.MQTT_3_1_1, false, PERSISTENT, NO_DELAY);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                // the session is reopened, the taken over connection is not the one bound to it anymore
                connectWithWill(newConnection, MqttVersion.MQTT_3_1_1, false, PERSISTENT, NO_DELAY);

                Optional<Mqtt5Publish> will = publishes.receive(2, TimeUnit.SECONDS);
                assertTrue(will.isPresent(), "The will of the taken over client must be published");
                verifyPayloadInUTF8(will.get(), "Goodbye");
                assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(),
                    "The close of the taken over connection must not publish the will again");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenPersistentSessionTakenOverWhenTheNewConnectionPublishesThenTheWillIsReceivedBefore()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, false, PERSISTENT, NO_DELAY);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                connectWithWill(newConnection, MqttVersion.MQTT_5, false, PERSISTENT, NO_DELAY);
                newConnection.publish(new MqttPublishMessage(
                    new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
                    new MqttPublishVariableHeader(WILL_TOPIC, 0, MqttProperties.NO_PROPERTIES),
                    Unpooled.wrappedBuffer("Hello again".getBytes(StandardCharsets.UTF_8))));

                Optional<Mqtt5Publish> first = publishes.receive(2, TimeUnit.SECONDS);
                assertTrue(first.isPresent(), "The will of the taken over client must be published");
                verifyPayloadInUTF8(first.get(), "Goodbye");
                Optional<Mqtt5Publish> second = publishes.receive(2, TimeUnit.SECONDS);
                assertTrue(second.isPresent(), "The message of the new connection must be received");
                verifyPayloadInUTF8(second.get(), "Hello again");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenDelayedWillWhenTheSessionEndsAtTheTakeoverThenTheWillIsNotPublished()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        int willDelay = 1;
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, false, PERSISTENT, willDelay);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                // Clean Start 1 ends the existing session, but its client connected again before the will delay
                // elapsed [MQTT-3.1.2-8], as when a delayed will scheduled by a lost connection is cancelled
                connectWithWill(newConnection, MqttVersion.MQTT_5, true, PERSISTENT, willDelay);

                assertFalse(publishes.receive(3, TimeUnit.SECONDS).isPresent(),
                    "A delayed will must not be published at a takeover, not even after its delay");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenDelayedWillOfASessionEndingWithItsConnectionWhenTakenOverThenTheWillIsNotPublished()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        int willDelay = 1;
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, true, ENDS_WITH_CONNECTION, willDelay);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                // with expiry 0 a lost connection makes the delayed will due at once; a takeover drops it as well
                connectWithWill(newConnection, MqttVersion.MQTT_5, true, PERSISTENT, willDelay);

                assertFalse(publishes.receive(3, TimeUnit.SECONDS).isPresent(),
                    "A delayed will must not be published at a takeover, also when the session ends with it");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenDelayedWillWhenTheSessionIsResumedByTheTakeoverThenTheWillIsNotPublished()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
        int willDelay = 1;
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, false, PERSISTENT, willDelay);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
            try {
                // [MQTT-3.1.3-9] a new connection to the session is opened before the will delay elapsed
                connectWithWill(newConnection, MqttVersion.MQTT_5, false, PERSISTENT, willDelay);

                assertFalse(publishes.receive(3, TimeUnit.SECONDS).isPresent(),
                    "A delayed will must not be published when its session is resumed");
            } finally {
                newConnection.shutdownConnection();
            }
        }
        willListener.disconnect();
    }

    @Test
    public void givenSessionEndingWithItsConnectionWhenTakenOverWithoutCleanStartThenItIsNotResumed()
        throws InterruptedException {
        connectWithWill(lowLevelClient, MqttVersion.MQTT_5, false, ENDS_WITH_CONNECTION, NO_DELAY);
        verifyTakeoverWithoutCleanStartGetsANewSession(MqttVersion.MQTT_5);
    }

    @Test
    public void givenMqtt3CleanSessionWhenTakenOverWithoutCleanSessionThenItIsNotResumed()
        throws InterruptedException {
        connectWithWill(lowLevelClient, MqttVersion.MQTT_3_1_1, true, ENDS_WITH_CONNECTION, NO_DELAY);
        verifyTakeoverWithoutCleanStartGetsANewSession(MqttVersion.MQTT_3_1_1);
    }

    /**
     * The session of lowLevelClient ends with its connection: the takeover ends it, a new one is created even if
     * the CONNECT asks to resume it [MQTT-3.2.2-3].
     */
    private void verifyTakeoverWithoutCleanStartGetsANewSession(MqttVersion version) throws InterruptedException {
        lowLevelClient.subscribe(WILL_TOPIC + "/old_subscription", MqttQoS.AT_MOST_ONCE);
        final Client newConnection = new Client("localhost").clientId(CLIENT_ID);
        try {
            final MqttConnAckMessage connAck = connectWithWill(newConnection, version, false, PERSISTENT, NO_DELAY);
            assertFalse(connAck.variableHeader().isSessionPresent(),
                "A session ending with its connection must not be resumed after a takeover");

            final Mqtt5BlockingClient publisher = createPublisherClient();
            publisher.publishWith()
                .topic(WILL_TOPIC + "/old_subscription")
                .qos(MqttQos.AT_MOST_ONCE)
                .payload("To the old session".getBytes(StandardCharsets.UTF_8))
                .send();
            publisher.disconnect();
            assertNull(newConnection.receiveNextMessage(Duration.ofSeconds(1)),
                "The subscriptions of the ended session must not be carried over");

            // the new session receives QoS1 messages
            newConnection.subscribe(WILL_TOPIC + "/new_subscription", MqttQoS.AT_LEAST_ONCE);
            final Mqtt5BlockingClient secondPublisher = createPublisherClient();
            secondPublisher.publishWith()
                .topic(WILL_TOPIC + "/new_subscription")
                .qos(MqttQos.AT_LEAST_ONCE)
                .payload("To the new session".getBytes(StandardCharsets.UTF_8))
                .send();
            secondPublisher.disconnect();
            final MqttMessage delivered = newConnection.receiveNextMessage(Duration.ofSeconds(2));
            assertTrue(delivered instanceof MqttPublishMessage, "A QoS1 message must reach the new session");
            assertEquals("To the new session",
                ((MqttPublishMessage) delivered).payload().toString(StandardCharsets.UTF_8));
            ReferenceCountUtil.release(delivered);
        } finally {
            newConnection.shutdownConnection();
        }
    }

    private static MqttConnAckMessage connectWithWill(Client client, MqttVersion version, boolean cleanStart,
                                                      int sessionExpiry, int willDelaySeconds)
        throws InterruptedException {
        MqttMessageBuilders.ConnectBuilder connect = MqttMessageBuilders.connect()
            .protocolVersion(version)
            .clientId(CLIENT_ID)
            .cleanSession(cleanStart)
            .keepAlive(60)
            .willFlag(true)
            .willTopic(WILL_TOPIC)
            .willQoS(MqttQoS.AT_LEAST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8));
        if (version == MqttVersion.MQTT_5) {
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), sessionExpiry));
            connect.properties(properties);
        }
        if (willDelaySeconds > 0) {
            MqttProperties willProperties = new MqttProperties();
            willProperties.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL.value(), willDelaySeconds));
            connect.willProperties(willProperties);
        }
        client.sendMessage(connect.build());
        MqttMessage connAck = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(connAck, "CONNACK must be received");
        assertEquals(MqttMessageType.CONNACK, connAck.fixedHeader().messageType());
        assertConnectionAccepted((MqttConnAckMessage) connAck, "Connection must be accepted");
        return (MqttConnAckMessage) connAck;
    }
}

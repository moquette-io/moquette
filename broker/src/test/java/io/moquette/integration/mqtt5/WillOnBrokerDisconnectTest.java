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
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static io.moquette.integration.mqtt5.TestUtils.assertConnectionAccepted;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When the broker closes a connection for a protocol error, the client didn't send a DISCONNECT: its will is
 * published (MQTT5 3.1.2.5, MQTT-3.1.2-8) and its session ends or is tracked for expiration as for any other lost
 * connection. What the client sent after the packet that made the broker close the connection is not processed.
 */
public class WillOnBrokerDisconnectTest extends AbstractServerIntegrationTest {

    private static final String CLIENT_ID = "misbehaving_client";
    private static final String WILL_TOPIC = "status/misbehaving_client";

    @Override
    public String clientName() {
        return CLIENT_ID;
    }

    @Test
    public void givenSessionEndingWithTheConnectionWhenTheBrokerDisconnectsThenWillIsPublishedAndSessionEnds()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            connectWithWill(lowLevelClient, true, 0);

            sendPublishWithTopicAlias(lowLevelClient);

            verifyDisconnectedForProtocolError(lowLevelClient);
            Optional<Mqtt5Publish> will = publishes.receive(2, TimeUnit.SECONDS);
            assertTrue(will.isPresent(), "The will must be published when the broker closes the connection");
            assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(), "The will must be published once");
        }
        willListener.disconnect();

        // the session ended with the connection: no session is present
        final Client reconnecting = new Client("localhost").clientId(CLIENT_ID);
        try {
            MqttConnAckMessage connAck = connectWithWill(reconnecting, false, 60);
            assertFalse(connAck.variableHeader().isSessionPresent(), "The session must end with the connection");
        } finally {
            reconnecting.shutdownConnection();
        }
    }

    @Test
    public void givenPersistentSessionWhenTheBrokerDisconnectsForProtocolErrorThenItExpires()
        throws InterruptedException {
        connectWithWill(lowLevelClient, false, 1);

        sendPublishWithTopicAlias(lowLevelClient);
        verifyDisconnectedForProtocolError(lowLevelClient);

        // the session expiry (1 s), then the period of the expired sessions cleaner (1 s), with a margin. A sleep,
        // not polling: nothing tells whether a disconnected session still exists, and reconnecting would resume it
        sleepSeconds(5);

        final Client reconnecting = new Client("localhost").clientId(CLIENT_ID);
        try {
            MqttConnAckMessage connAck = connectWithWill(reconnecting, false, 60);
            assertFalse(connAck.variableHeader().isSessionPresent(), "The session must expire");
        } finally {
            reconnecting.shutdownConnection();
        }
    }

    @Test
    public void givenPublishesPipelinedAfterATopicAliasProtocolErrorThenTheyAreNotProcessed()
        throws InterruptedException {
        verifyPublishPipelinedAfterProtocolErrorIsNotProcessed(publishWithTopicAlias(),
            MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
    }

    @Test
    public void givenPublishesPipelinedAfterAnInvalidPayloadFormatThenTheyAreNotProcessed()
        throws InterruptedException {
        // the payload format is checked on the session loop, where the following PUBLISH is normally already queued
        verifyPublishPipelinedAfterProtocolErrorIsNotProcessed(invalidUtf8Publish(),
            MqttReasonCodes.Disconnect.PAYLOAD_FORMAT_INVALID);
    }

    @Test
    public void givenDisconnectPipelinedAfterAnInvalidPayloadFormatThenTheWillIsPublished()
        throws InterruptedException {
        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            connectWithWill(lowLevelClient, true, 0);

            // the payload format is checked on the session loop, where the DISCONNECT is normally already queued: the
            // broker closed the connection first, so the DISCONNECT is not processed and doesn't drop the will
            lowLevelClient.sendMessagesTogether(invalidUtf8Publish(),
                MqttMessageBuilders.disconnect()
                    .reasonCode(MqttReasonCodes.Disconnect.NORMAL_DISCONNECT.byteValue())
                    .build());

            Optional<Mqtt5Publish> will = publishes.receive(2, TimeUnit.SECONDS);
            assertTrue(will.isPresent(), "The will must be published when the broker closed the connection first");
        }
        willListener.disconnect();
    }

    private void verifyPublishPipelinedAfterProtocolErrorIsNotProcessed(MqttPublishMessage faulty,
                                                                       MqttReasonCodes.Disconnect reason)
        throws InterruptedException {
        final Mqtt5BlockingClient listener = createHiveBlockingClient("pipelined_listener");
        subscribe(listener, "pipelined/topic", MqttQos.AT_MOST_ONCE);
        connectWithWill(lowLevelClient, true, 0);

        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = listener.publishes(MqttGlobalPublishFilter.ALL)) {
            lowLevelClient.sendMessagesTogether(faulty,
                publishOn("pipelined/topic", MqttQoS.AT_MOST_ONCE, 0),
                publishOn("pipelined/topic", MqttQoS.AT_LEAST_ONCE, 1),
                publishOn("pipelined/topic", MqttQoS.EXACTLY_ONCE, 2));

            MqttMessage disconnect = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
            assertNotNull(disconnect, "The broker must send a DISCONNECT");
            assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
            assertEquals(reason.byteValue(),
                ((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader()).reasonCode());
            assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(),
                "What the client sent after the packet that made the broker close the connection must be dropped");
        }
        listener.disconnect();
    }

    private static MqttPublishMessage invalidUtf8Publish() {
        // payload format 1 declares UTF-8, the payload isn't
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
            MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1));
        return new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
            new MqttPublishVariableHeader("some/topic", 0, properties),
            Unpooled.wrappedBuffer(new byte[]{(byte) 0xFF, (byte) 0xFE}));
    }

    private static MqttPublishMessage publishOn(String topic, MqttQoS qos, int packetId) {
        return new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0),
            new MqttPublishVariableHeader(topic, packetId, MqttProperties.NO_PROPERTIES),
            Unpooled.copiedBuffer("after the error", StandardCharsets.UTF_8));
    }

    private static void sendPublishWithTopicAlias(Client client) {
        client.publish(publishWithTopicAlias());
    }

    private static MqttPublishMessage publishWithTopicAlias() {
        // Topic Alias is not enabled on the broker: using it is a protocol error
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 1));
        return new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
            new MqttPublishVariableHeader("some/topic", 0, properties),
            Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8));
    }

    private static void verifyDisconnectedForProtocolError(Client client) throws InterruptedException {
        MqttMessage disconnect = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(disconnect, "The broker must send a DISCONNECT");
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
            ((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader()).reasonCode());
        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> !client.isConnected());
    }

    private static MqttConnAckMessage connectWithWill(Client client, boolean cleanStart, int sessionExpiry)
        throws InterruptedException {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
            MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), sessionExpiry));
        client.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(CLIENT_ID)
            .cleanSession(cleanStart)
            .keepAlive(60)
            .properties(properties)
            .willFlag(true)
            .willTopic(WILL_TOPIC)
            .willQoS(MqttQoS.AT_LEAST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8))
            .build());
        MqttMessage connAck = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(connAck, "CONNACK must be received");
        assertEquals(MqttMessageType.CONNACK, connAck.fixedHeader().messageType());
        assertConnectionAccepted((MqttConnAckMessage) connAck, "Connection must be accepted");
        return (MqttConnAckMessage) connAck;
    }
}

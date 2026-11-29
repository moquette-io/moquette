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

import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import io.moquette.testclient.Client;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;

import static io.moquette.integration.mqtt5.TestUtils.assertConnectionAccepted;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * MQTT-3.1.2-24 the server doesn't send a packet bigger than the Maximum Packet Size the client announced, and
 * MQTT-3.1.2-25 behaves as if it was sent: the messages that follow are delivered.
 */
public class MaximumPacketSizeTest extends AbstractServerIntegrationTest {

    private static final String TOPIC = "/test/maximum_packet_size";
    private static final int CLIENT_MAXIMUM_PACKET_SIZE = 128;
    private static final int RECEIVE_MAXIMUM = 2;

    @Override
    public String clientName() {
        return "constrained_subscriber";
    }

    @Test
    public void givenClientWithMaximumPacketSizeWhenBiggerMessagesArePublishedThenTheyAreNotSentAndTheFollowingAre()
        throws InterruptedException {
        // a small Receive Maximum: if the discarded messages took its send slots, nothing could follow them
        connect(lowLevelClient, true, null, RECEIVE_MAXIMUM, CLIENT_MAXIMUM_PACKET_SIZE);
        lowLevelClient.subscribe(TOPIC, MqttQoS.AT_LEAST_ONCE);

        Mqtt5BlockingClient publisher = createPublisherClient();
        for (int i = 0; i < RECEIVE_MAXIMUM + 2; i++) {
            publisher.publishWith()
                .topic(TOPIC)
                .qos(MqttQos.AT_LEAST_ONCE)
                .payload(bigPayload())
                .send();
        }
        publisher.publishWith()
            .topic(TOPIC)
            .qos(MqttQos.AT_LEAST_ONCE)
            .payload("small".getBytes(StandardCharsets.UTF_8))
            .send();
        publisher.disconnect();

        MqttMessage received = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(received, "The message within the Maximum Packet Size must be received");
        assertEquals(MqttMessageType.PUBLISH, received.fixedHeader().messageType());
        MqttPublishMessage publish = (MqttPublishMessage) received;
        assertEquals("small", publish.payload().toString(StandardCharsets.UTF_8),
            "The messages bigger than the Maximum Packet Size must not be sent");
        int packetId = publish.variableHeader().packetId();
        publish.release();
        acknowledge(packetId);
        assertNull(lowLevelClient.receiveNextMessage(Duration.ofMillis(500)), "No other message must be sent");
    }

    @Test
    public void givenClientWithMaximumPacketSizeWhenBiggerQoS0MessageIsPublishedThenItIsNotSentAndTheFollowingIs()
        throws InterruptedException {
        connectWithMaximumPacketSize();
        lowLevelClient.subscribe(TOPIC, MqttQoS.AT_MOST_ONCE);

        Mqtt5BlockingClient publisher = createPublisherClient();
        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_MOST_ONCE).payload(bigPayload()).send();
        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_MOST_ONCE)
            .payload("small".getBytes(StandardCharsets.UTF_8)).send();
        publisher.disconnect();

        verifyNextPublishIs("small").release();
        assertNull(lowLevelClient.receiveNextMessage(Duration.ofMillis(500)), "No other message must be sent");
    }

    @Test
    public void givenQueuedMessagesWhenOneIsBiggerThanTheMaximumPacketSizeThenItIsNotSentAndTheFollowingIs()
        throws InterruptedException {
        // receive maximum 1: the second and the following messages wait in the session's queue
        connect(lowLevelClient, true, null, 1, CLIENT_MAXIMUM_PACKET_SIZE);
        lowLevelClient.subscribe(TOPIC, MqttQoS.AT_LEAST_ONCE);

        Mqtt5BlockingClient publisher = createPublisherClient();
        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE)
            .payload("first".getBytes(StandardCharsets.UTF_8)).send();
        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE).payload(bigPayload()).send();
        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE)
            .payload("small".getBytes(StandardCharsets.UTF_8)).send();
        publisher.disconnect();

        MqttPublishMessage first = verifyNextPublishIs("first");
        int firstPacketId = first.variableHeader().packetId();
        first.release();
        // the acknowledge drains the queue
        acknowledge(firstPacketId);

        MqttPublishMessage small = verifyNextPublishIs("small");
        int smallPacketId = small.variableHeader().packetId();
        small.release();
        acknowledge(smallPacketId);
        assertNull(lowLevelClient.receiveNextMessage(Duration.ofMillis(500)), "No other message must be sent");
    }

    @Test
    public void givenNotAckedMessagesWhenClientReconnectsWithSmallerMaximumThenTheyAreNotResentAndTheSmallOneIs()
        throws InterruptedException {
        // a persistent session without limit on the packet size
        connect(lowLevelClient, false, 3600, null, null);
        lowLevelClient.subscribe(TOPIC, MqttQoS.AT_LEAST_ONCE);

        Mqtt5BlockingClient publisher = createPublisherClient();
        final int notAcked = 3;
        for (int i = 0; i < notAcked; i++) {
            publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE).payload(bigPayload()).send();
        }
        for (int i = 0; i < notAcked; i++) {
            MqttMessage received = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
            assertNotNull(received, "The big messages are sent to a client without Maximum Packet Size");
            ((MqttPublishMessage) received).release();
        }
        // never acknowledged
        lowLevelClient.disconnect();
        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> !lowLevelClient.isConnected());

        publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE)
            .payload("small".getBytes(StandardCharsets.UTF_8)).send();
        publisher.disconnect();

        // more not acked messages than the receive maximum: they are resent in partitions, and every one is
        // bigger than the Maximum Packet Size now announced
        final Client reconnected = new Client("localhost").clientId(clientName());
        try {
            connect(reconnected, false, 3600, 2, CLIENT_MAXIMUM_PACKET_SIZE);

            MqttMessage received = reconnected.receiveNextMessage(Duration.ofSeconds(3));
            assertNotNull(received, "The message published while offline must be received");
            assertEquals(MqttMessageType.PUBLISH, received.fixedHeader().messageType());
            MqttPublishMessage publish = (MqttPublishMessage) received;
            assertEquals("small", publish.payload().toString(StandardCharsets.UTF_8),
                "The messages bigger than the Maximum Packet Size must not be resent");
            publish.release();
        } finally {
            reconnected.shutdownConnection();
        }
    }

    @Test
    public void givenConnectWithMaximumPacketSizeZeroThenItIsRefusedAsProtocolError() throws InterruptedException {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), 0));
        lowLevelClient.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(clientName())
            .cleanSession(true)
            .keepAlive(60)
            .properties(props)
            .build());

        MqttMessage connAck = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(connAck, "CONNACK must be received");
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
            ((MqttConnAckMessage) connAck).variableHeader().connectReturnCode(),
            "MQTT5 3.1.2.11.4 Maximum Packet Size zero is a protocol error");
    }

    private static byte[] bigPayload() {
        final byte[] bigPayload = new byte[CLIENT_MAXIMUM_PACKET_SIZE * 2];
        Arrays.fill(bigPayload, (byte) 'x');
        return bigPayload;
    }

    private MqttPublishMessage verifyNextPublishIs(String expectedPayload) throws InterruptedException {
        MqttMessage received = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(received, "The message within the Maximum Packet Size must be received");
        assertEquals(MqttMessageType.PUBLISH, received.fixedHeader().messageType());
        MqttPublishMessage publish = (MqttPublishMessage) received;
        assertEquals(expectedPayload, publish.payload().toString(StandardCharsets.UTF_8),
            "The messages bigger than the Maximum Packet Size must not be sent");
        return publish;
    }

    private void connectWithMaximumPacketSize() throws InterruptedException {
        connect(lowLevelClient, true, null, null, CLIENT_MAXIMUM_PACKET_SIZE);
    }

    private void connect(Client client, boolean cleanStart, Integer sessionExpiry, Integer receiveMaximum,
                         Integer maximumPacketSize) throws InterruptedException {
        MqttProperties props = new MqttProperties();
        if (sessionExpiry != null) {
            props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), sessionExpiry));
        }
        if (receiveMaximum != null) {
            props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value(), receiveMaximum));
        }
        if (maximumPacketSize != null) {
            props.add(new MqttProperties.IntegerProperty(
                MqttProperties.MqttPropertyType.MAXIMUM_PACKET_SIZE.value(), maximumPacketSize));
        }
        client.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(clientName())
            .cleanSession(cleanStart)
            .keepAlive(60)
            .properties(props)
            .build());
        MqttMessage connAck = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(connAck, "CONNACK must be received");
        assertConnectionAccepted((MqttConnAckMessage) connAck, "Connection must be accepted");
    }
}

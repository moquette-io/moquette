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
import io.moquette.broker.Server;
import io.moquette.broker.config.FluentConfig;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.security.AcceptAllAuthenticator;
import io.moquette.broker.security.IAuthorizatorPolicy;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static io.moquette.broker.ConnectionTestUtils.EMPTY_OBSERVERS;
import static io.moquette.integration.mqtt5.TestUtils.assertConnectionAccepted;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A QoS1 or QoS2 PUBLISH that the broker doesn't forward, because the client is not authorized to write the
 * topic or because the topic is reserved, has to be acknowledged anyway, else the client
 * keeps it in flight and its in flight window fills up. MQTT 3.1.1 and MQTT 5 clients are both covered here,
 * with the low level client of the MQTT 5 integration tests.
 */
public class RefusedPublishAcknowledgementTest extends AbstractServerIntegrationTest {

    private static final String FORBIDDEN_TOPIC = "forbidden/topic";
    private static final String ALLOWED_TOPIC = "allowed/topic";
    private static final int RECEIVE_MAXIMUM = 5;

    @Override
    public String clientName() {
        return "refused_publisher";
    }

    @Override
    protected void startServer(String dbPath) throws IOException {
        IConfig config = new FluentConfig()
            .dataPath(dbPath)
            .enablePersistence()
            .port(1883)
            .disableTelemetry()
            .persistentQueueType(FluentConfig.PersistentQueueType.SEGMENTED)
            .receiveMaximum(RECEIVE_MAXIMUM)
            .build();
        final IAuthorizatorPolicy writeForbiddenTopicDenied = new IAuthorizatorPolicy() {
            @Override
            public boolean canWrite(Topic topic, String user, String client) {
                return !FORBIDDEN_TOPIC.equals(topic.toString());
            }

            @Override
            public boolean canRead(Topic topic, String user, String client) {
                return true;
            }
        };
        broker = new Server();
        broker.startServer(config, EMPTY_OBSERVERS, null, new AcceptAllAuthenticator(), writeForbiddenTopicDenied);
    }

    @Test
    public void givenMqtt5ClientWhenPublishQoS1OnNotAuthorizedTopicThenPubAckWithNotAuthorized() throws InterruptedException {
        connectLowLevel();

        lowLevelClient.publish(publish(FORBIDDEN_TOPIC, MqttQoS.AT_LEAST_ONCE, 1));

        verifyAnswer(MqttMessageType.PUBACK, 1, MqttReasonCodes.PubAck.NOT_AUTHORIZED.byteValue());
    }

    @Test
    public void givenMqtt5ClientWhenPublishQoS2OnNotAuthorizedTopicThenPubRecWithNotAuthorizedAndNoQuotaIsLost() throws InterruptedException {
        connectLowLevel();

        // more refused PUBLISHes than the receive maximum: each one must give its slot back
        for (int i = 1; i <= 2 * RECEIVE_MAXIMUM; i++) {
            lowLevelClient.publish(publish(FORBIDDEN_TOPIC, MqttQoS.EXACTLY_ONCE, i));
            verifyAnswer(MqttMessageType.PUBREC, i, MqttReasonCodes.PubRec.NOT_AUTHORIZED.byteValue());
        }

        // the connection is still open and an authorized QoS2 PUBLISH flows normally
        int packetId = 2 * RECEIVE_MAXIMUM + 1;
        lowLevelClient.publish(publish(ALLOWED_TOPIC, MqttQoS.EXACTLY_ONCE, packetId));
        verifyAnswer(MqttMessageType.PUBREC, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        assertTrue(lowLevelClient.isConnected(), "Refused QoS2 publishes must not exhaust the receive maximum");
    }

    @Test
    public void givenMqtt5ClientWhenPublishQoS1OnReservedTopicThenPubAckWithTopicNameInvalid() throws InterruptedException {
        connectLowLevel();

        lowLevelClient.publish(publish("$SYS/topic", MqttQoS.AT_LEAST_ONCE, 1));

        verifyAnswer(MqttMessageType.PUBACK, 1, MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue());
    }

    @Test
    public void givenMqtt5ClientWhenPublishQoS2OnReservedTopicThenPubRecWithTopicNameInvalidAndNoQuotaIsLost() throws InterruptedException {
        connectLowLevel();

        for (int i = 1; i <= 2 * RECEIVE_MAXIMUM; i++) {
            lowLevelClient.publish(publish("$SYS/topic", MqttQoS.EXACTLY_ONCE, i));
            verifyAnswer(MqttMessageType.PUBREC, i, MqttReasonCodes.PubRec.TOPIC_NAME_INVALID.byteValue());
        }

        int packetId = 2 * RECEIVE_MAXIMUM + 1;
        lowLevelClient.publish(publish(ALLOWED_TOPIC, MqttQoS.EXACTLY_ONCE, packetId));
        verifyAnswer(MqttMessageType.PUBREC, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        assertTrue(lowLevelClient.isConnected(), "Refused QoS2 publishes must not exhaust the receive maximum");
    }

    @Test
    public void givenMqtt5ClientWhenPublishQoS2WithInvalidUtf8PayloadThenPubRecWithPayloadFormatInvalidAndNoQuotaIsLost() throws InterruptedException {
        connectLowLevel();

        // PUBREC with an error reason code ends the flow: the stored message and the quota slot must be released
        for (int i = 1; i <= 2 * RECEIVE_MAXIMUM; i++) {
            lowLevelClient.publish(publishWithInvalidUtf8Payload(ALLOWED_TOPIC, i));
            verifyAnswer(MqttMessageType.PUBREC, i, MqttReasonCodes.PubRec.PAYLOAD_FORMAT_INVALID.byteValue());
        }

        int packetId = 2 * RECEIVE_MAXIMUM + 1;
        lowLevelClient.publish(publish(ALLOWED_TOPIC, MqttQoS.EXACTLY_ONCE, packetId));
        verifyAnswer(MqttMessageType.PUBREC, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        assertTrue(lowLevelClient.isConnected(), "Refused QoS2 publishes must not exhaust the receive maximum");
    }

    @Test
    public void givenMqtt3ClientWhenPublishQoS2OnNotAuthorizedTopicThenTheFlowCompletesAndNoQuotaIsLost() throws InterruptedException {
        connectMqtt3();

        // the positive PUBREC keeps the regular flow: the PUBREL discards the stored message and frees the slot
        for (int i = 1; i <= 2 * RECEIVE_MAXIMUM; i++) {
            lowLevelClient.publish(publish(FORBIDDEN_TOPIC, MqttQoS.EXACTLY_ONCE, i));
            verifyAnswer(MqttMessageType.PUBREC, i, MqttReasonCodes.PubRec.SUCCESS.byteValue());
            lowLevelClient.sendMessage(new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 0),
                MqttMessageIdVariableHeader.from(i)));
            verifyAnswer(MqttMessageType.PUBCOMP, i, (byte) 0);
        }
        assertTrue(lowLevelClient.isConnected(), "Refused QoS2 publishes must not exhaust the receive maximum");
    }

    @Test
    public void givenMqtt3ClientWhenPublishQoS1OnNotAuthorizedTopicThenItIsAcknowledgedAndNotDelivered() throws Exception {
        Mqtt5BlockingClient subscriber = createHiveBlockingClient("forbidden_reader");
        subscribe(subscriber, FORBIDDEN_TOPIC, MqttQos.AT_LEAST_ONCE);

        verifyNoPublish(subscriber, v -> {
            try {
                connectMqtt3();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            lowLevelClient.publish(publish(FORBIDDEN_TOPIC, MqttQoS.AT_LEAST_ONCE, 1));
            try {
                verifyAnswer(MqttMessageType.PUBACK, 1, MqttReasonCodes.PubAck.SUCCESS.byteValue());
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }, Duration.ofSeconds(1), "A not authorized PUBLISH must not be delivered");
        subscriber.disconnect();
    }

    @Test
    public void givenMqtt3ClientWhenPublishQoS1OnReservedTopicThenItIsAcknowledged() throws InterruptedException {
        connectMqtt3();

        lowLevelClient.publish(publish("$SYS/topic", MqttQoS.AT_LEAST_ONCE, 1));

        verifyAnswer(MqttMessageType.PUBACK, 1, MqttReasonCodes.PubAck.SUCCESS.byteValue());
        assertTrue(lowLevelClient.isConnected());
    }

    @Test
    public void givenMqtt3ClientWhenPublishQoS2OnReservedTopicThenTheFlowCompletes() throws InterruptedException {
        connectMqtt3();

        lowLevelClient.publish(publish("$SYS/topic", MqttQoS.EXACTLY_ONCE, 1));
        verifyAnswer(MqttMessageType.PUBREC, 1, MqttReasonCodes.PubRec.SUCCESS.byteValue());

        lowLevelClient.sendMessage(new MqttMessage(
            new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 0),
            MqttMessageIdVariableHeader.from(1)));
        verifyAnswer(MqttMessageType.PUBCOMP, 1, (byte) 0);
        assertTrue(lowLevelClient.isConnected());
    }

    @Test
    public void givenMqtt3ClientWhenQoS2OnReservedTopicExceedsTheReceiveMaximumThenTheConnectionIsClosed() throws InterruptedException {
        connectMqtt3();

        // no PUBREL: each PUBLISH keeps its slot
        for (int i = 1; i <= RECEIVE_MAXIMUM; i++) {
            lowLevelClient.publish(publish("$SYS/topic", MqttQoS.EXACTLY_ONCE, i));
            verifyAnswer(MqttMessageType.PUBREC, i, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        }
        lowLevelClient.publish(publish("$SYS/topic", MqttQoS.EXACTLY_ONCE, RECEIVE_MAXIMUM + 1));

        Awaitility.await()
            .atMost(2, TimeUnit.SECONDS)
            .until(() -> !lowLevelClient.isConnected());
    }

    private void connectMqtt3() throws InterruptedException {
        lowLevelClient.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId(clientName())
            .cleanSession(true)
            .keepAlive(2)
            .build());
        MqttMessage connAck = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(connAck, "CONNACK must be received");
        assertConnectionAccepted((MqttConnAckMessage) connAck, "Connection must be accepted");
    }

    private void verifyAnswer(MqttMessageType expectedType, int expectedPacketId, byte expectedReasonCode) throws InterruptedException {
        MqttMessage received = lowLevelClient.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(received, "The PUBLISH must be answered with a " + expectedType);
        assertEquals(expectedType, received.fixedHeader().messageType());
        Object header = received.variableHeader();
        if (header instanceof MqttPubReplyMessageVariableHeader) {
            MqttPubReplyMessageVariableHeader reply = (MqttPubReplyMessageVariableHeader) header;
            assertEquals(expectedPacketId, reply.messageId());
            assertEquals(expectedReasonCode, reply.reasonCode());
        } else {
            // a reply without reason code means success
            assertEquals(expectedPacketId, ((MqttMessageIdVariableHeader) header).messageId());
            assertEquals((byte) 0, expectedReasonCode, "Expected a reason code but none was sent");
        }
    }

    private static MqttPublishMessage publishWithInvalidUtf8Payload(String topic, int packetId) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
            MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1));
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.EXACTLY_ONCE, false, 0);
        MqttPublishVariableHeader variableHeader = new MqttPublishVariableHeader(topic, packetId, properties);
        return new MqttPublishMessage(fixedHeader, variableHeader, Unpooled.wrappedBuffer(new byte[] {(byte) 0xFF, (byte) 0xFE}));
    }

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0);
        MqttPublishVariableHeader variableHeader = new MqttPublishVariableHeader(topic, packetId, MqttProperties.NO_PROPERTIES);
        return new MqttPublishMessage(fixedHeader, variableHeader,
            Unpooled.wrappedBuffer("payload".getBytes(StandardCharsets.UTF_8)));
    }
}

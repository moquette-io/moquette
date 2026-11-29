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

import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import com.hivemq.client.mqtt.mqtt5.message.connect.Mqtt5Connect;
import com.hivemq.client.mqtt.mqtt5.message.connect.Mqtt5ConnectBuilder;
import com.hivemq.client.mqtt.mqtt5.message.connect.connack.Mqtt5ConnAckReasonCode;
import com.hivemq.client.mqtt.mqtt5.message.disconnect.Mqtt5Disconnect;
import com.hivemq.client.mqtt.mqtt5.message.disconnect.Mqtt5DisconnectReasonCode;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5WillPublishBuilder;
import io.moquette.testclient.Client;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A will with Will Retain set is published as a retained message (MQTT3 MQTT-3.1.2-17, MQTT5 MQTT-3.1.2-15): a
 * client that subscribes after the will was fired receives it.
 */
public class RetainedWillTest extends AbstractServerIntegrationWithoutClientFixture {

    private static final String WILL_TOPIC = "status/client_with_will";

    @Test
    public void givenRetainedWillWhenTheConnectionEndsWithoutNormalDisconnectThenALateSubscriberReceivesIt()
        throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 0, null);

        disconnectTriggeringTheWill(clientWithWill);

        verifyRetainedReceivedByALateSubscriber("Goodbye", Duration.ofSeconds(2));
    }

    @Test
    public void givenRetainedWillWithDelayWhenItIsFiredThenALateSubscriberReceivesIt() throws InterruptedException {
        // the session outlives the will delay: else the will is published when the session ends, at the disconnect
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 3, null, 60);

        disconnectTriggeringTheWill(clientWithWill);
        // before its delay elapsed the will is neither published nor retained
        verifyNoRetainedReceivedByALateSubscriber();
        // published, and retained, once its delay elapsed
        Awaitility.await().atMost(6, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
            .untilAsserted(() -> verifyRetainedReceivedByALateSubscriber("Goodbye", Duration.ofMillis(500)));
    }

    @Test
    public void givenMqtt3ClientWithRetainedWillWhenItsConnectionIsLostThenALateSubscriberReceivesIt()
        throws InterruptedException {
        final Client clientWithWill = new Client("localhost").clientId("client_with_will");
        connectMqtt3WithRetainedWill(clientWithWill, WILL_TOPIC);

        // the connection is closed without DISCONNECT
        clientWithWill.shutdownConnection();

        verifyRetainedReceivedByALateSubscriber("Goodbye", Duration.ofSeconds(2));
    }

    @Test
    public void givenRetainedWillOnATopicWithWildcardsWhenItIsFiredThenItIsNotRetained()
        throws InterruptedException {
        final Client clientWithWill = new Client("localhost").clientId("client_with_will");
        connectMqtt3WithRetainedWill(clientWithWill, "status/+");

        clientWithWill.shutdownConnection();
        TimeUnit.SECONDS.sleep(1);

        final Mqtt5BlockingClient lateSubscriber = createHiveBlockingClient("late_subscriber");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = lateSubscriber.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(lateSubscriber, "status/#", MqttQos.AT_LEAST_ONCE);
            assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(),
                "A will whose topic has wildcards must not be retained");
        } finally {
            lateSubscriber.disconnect();
        }
    }

    @Test
    public void givenRetainedWillWithQoS0WhenItIsFiredThenItReplacesTheRetainedMessage() throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_MOST_ONCE, 0, null);
        clientWithWill.publishWith()
            .topic(WILL_TOPIC)
            .payload("Online".getBytes(StandardCharsets.UTF_8))
            .qos(MqttQos.AT_LEAST_ONCE)
            .retain(true)
            .send();

        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
            Optional<Mqtt5Publish> retained = publishes.receive(2, TimeUnit.SECONDS);
            assertTrue(retained.isPresent(), "The retained message must be there before the will");
            verifyPayloadInUTF8(retained.get(), "Online");

            disconnectTriggeringTheWill(clientWithWill);
            Optional<Mqtt5Publish> will = publishes.receive(2, TimeUnit.SECONDS);
            assertTrue(will.isPresent(), "The will must be published");
            verifyPayloadInUTF8(will.get(), "Goodbye");
        }
        willListener.disconnect();

        // a retained message at QoS0 is stored as well (MQTT5 MQTT-3.3.1-5)
        verifyRetainedReceivedByALateSubscriber("Goodbye", Duration.ofSeconds(2));
    }

    @Test
    public void givenRetainedMessageWhenARetainedWillWithEmptyPayloadIsFiredThenTheRetainedMessageIsCleared()
        throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 0, null, 0, new byte[0]);
        publishRetainedOnline(clientWithWill, null);

        final Mqtt5BlockingClient willListener = createHiveBlockingClient("will_listener");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = willListener.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(willListener, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
            assertTrue(publishes.receive(2, TimeUnit.SECONDS).isPresent(),
                "The retained message must be there before the will");

            disconnectTriggeringTheWill(clientWithWill);
            assertTrue(publishes.receive(2, TimeUnit.SECONDS).isPresent(), "The will must be published");
        }
        willListener.disconnect();

        // a retained will with an empty payload clears the topic, as a retained PUBLISH does
        verifyNoRetainedReceivedByALateSubscriber();
    }

    @Test
    public void givenRetainedMessageWithoutExpiryWhenAWillWithMessageExpiryIsFiredThenOnlyTheWillIsRetained()
        throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 0, 60L);
        publishRetainedOnline(clientWithWill, null);

        disconnectTriggeringTheWill(clientWithWill);

        verifyOnlyRetainedReceivedByALateSubscriber("Goodbye");
    }

    @Test
    public void givenRetainedMessageWithExpiryWhenAWillWithoutMessageExpiryIsFiredThenTheWillOutlivesThatExpiry()
        throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 0, null);
        publishRetainedOnline(clientWithWill, 1L);

        disconnectTriggeringTheWill(clientWithWill);
        // the expiry of the replaced message passes, the expiration check runs every second
        TimeUnit.SECONDS.sleep(3);

        verifyOnlyRetainedReceivedByALateSubscriber("Goodbye");
    }

    @Test
    public void givenRetainedMessageWithExpiryWhenAnInternalPublishRetainsWithoutThenItOutlivesThatExpiry()
        throws InterruptedException {
        final Mqtt5BlockingClient publisher = createHiveBlockingClient("publisher");
        publishRetainedOnline(publisher, 1L);
        publisher.disconnect();

        final MqttPublishMessage internal = MqttMessageBuilders.publish()
            .topicName(WILL_TOPIC)
            .retained(true)
            .qos(MqttQoS.AT_LEAST_ONCE)
            .payload(Unpooled.copiedBuffer("Internal", StandardCharsets.UTF_8))
            .build();
        broker.internalPublish(internal, "embedding_application");
        // the expiry of the replaced message passes, the expiration check runs every second
        TimeUnit.SECONDS.sleep(3);

        verifyOnlyRetainedReceivedByALateSubscriber("Internal");
    }

    @Test
    public void givenRetainedWillWithMessageExpiryWhenItIsExpiredThenALateSubscriberDoesNotReceiveIt()
        throws InterruptedException {
        final Mqtt5BlockingClient clientWithWill = connectWithWill(MqttQos.AT_LEAST_ONCE, 0, 1L);

        disconnectTriggeringTheWill(clientWithWill);
        TimeUnit.SECONDS.sleep(3);

        verifyNoRetainedReceivedByALateSubscriber();
    }

    private static Mqtt5BlockingClient connectWithWill(MqttQos willQos, int delayInSeconds, Long messageExpiry) {
        return connectWithWill(willQos, delayInSeconds, messageExpiry, 0);
    }

    private static Mqtt5BlockingClient connectWithWill(MqttQos willQos, int delayInSeconds, Long messageExpiry,
                                                       long sessionExpiry) {
        return connectWithWill(willQos, delayInSeconds, messageExpiry, sessionExpiry,
            "Goodbye".getBytes(StandardCharsets.UTF_8));
    }

    private static Mqtt5BlockingClient connectWithWill(MqttQos willQos, int delayInSeconds, Long messageExpiry,
                                                       long sessionExpiry, byte[] willPayload) {
        Mqtt5WillPublishBuilder.Nested.Complete<? extends Mqtt5ConnectBuilder> willBuilder = Mqtt5Connect.builder()
            .keepAlive(10)
            .sessionExpiryInterval(sessionExpiry)
            .willPublish()
                .topic(WILL_TOPIC)
                .payload(willPayload)
                .qos(willQos)
                .retain(true)
                .delayInterval(delayInSeconds);
        if (messageExpiry != null) {
            willBuilder = willBuilder.messageExpiryInterval(messageExpiry);
        }
        final Mqtt5ConnectBuilder connectBuilder = willBuilder.applyWillPublish();
        final Mqtt5BlockingClient client = MqttClient.builder()
            .useMqttVersion5()
            .identifier("client_with_will")
            .serverHost("localhost")
            .serverPort(1883)
            .buildBlocking();
        assertEquals(Mqtt5ConnAckReasonCode.SUCCESS, client.connect(connectBuilder.build()).getReasonCode(),
            "Client with will must be connected");
        return client;
    }

    private static void connectMqtt3WithRetainedWill(Client client, String willTopic) throws InterruptedException {
        client.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId("client_with_will")
            .cleanSession(true)
            .keepAlive(10)
            .willFlag(true)
            .willRetain(true)
            .willTopic(willTopic)
            .willQoS(MqttQoS.AT_LEAST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8))
            .build());
        final MqttMessage connAck = client.receiveNextMessage(Duration.ofSeconds(2));
        assertTrue(connAck instanceof MqttConnAckMessage, "CONNACK must be received");
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
            ((MqttConnAckMessage) connAck).variableHeader().connectReturnCode(), "Connection must be accepted");
    }

    private static void disconnectTriggeringTheWill(Mqtt5BlockingClient clientWithWill) {
        clientWithWill.disconnect(Mqtt5Disconnect.builder()
            .reasonCode(Mqtt5DisconnectReasonCode.MALFORMED_PACKET)
            .build());
    }

    private static void verifyRetainedReceivedByALateSubscriber(String expectedPayload, Duration timeout)
        throws InterruptedException {
        final Mqtt5BlockingClient lateSubscriber = createHiveBlockingClient("late_subscriber");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = lateSubscriber.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(lateSubscriber, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
            Optional<Mqtt5Publish> received = publishes.receive(timeout.toMillis(), TimeUnit.MILLISECONDS);
            assertTrue(received.isPresent(), "The retained will must be received by a late subscriber");
            assertTrue(received.get().isRetain(), "The will must be received as retained");
            verifyPayloadInUTF8(received.get(), expectedPayload);
        } finally {
            lateSubscriber.disconnect();
        }
    }

    private static void publishRetainedOnline(Mqtt5BlockingClient client, Long messageExpiry) {
        if (messageExpiry == null) {
            client.publishWith()
                .topic(WILL_TOPIC)
                .payload("Online".getBytes(StandardCharsets.UTF_8))
                .qos(MqttQos.AT_LEAST_ONCE)
                .retain(true)
                .send();
        } else {
            client.publishWith()
                .topic(WILL_TOPIC)
                .payload("Online".getBytes(StandardCharsets.UTF_8))
                .qos(MqttQos.AT_LEAST_ONCE)
                .retain(true)
                .messageExpiryInterval(messageExpiry)
                .send();
        }
    }

    private static void verifyOnlyRetainedReceivedByALateSubscriber(String expectedPayload)
        throws InterruptedException {
        final Mqtt5BlockingClient lateSubscriber = createHiveBlockingClient("late_subscriber");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = lateSubscriber.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(lateSubscriber, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
            Optional<Mqtt5Publish> received = publishes.receive(2, TimeUnit.SECONDS);
            assertTrue(received.isPresent(), "A retained message must be received by a late subscriber");
            assertTrue(received.get().isRetain(), "The message must be received as retained");
            verifyPayloadInUTF8(received.get(), expectedPayload);
            assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(),
                "The last retained message must have replaced the one retained before it");
        } finally {
            lateSubscriber.disconnect();
        }
    }

    private static void verifyNoRetainedReceivedByALateSubscriber() throws InterruptedException {
        final Mqtt5BlockingClient lateSubscriber = createHiveBlockingClient("late_subscriber");
        try (Mqtt5BlockingClient.Mqtt5Publishes publishes = lateSubscriber.publishes(MqttGlobalPublishFilter.ALL)) {
            subscribe(lateSubscriber, WILL_TOPIC, MqttQos.AT_LEAST_ONCE);
            assertFalse(publishes.receive(1, TimeUnit.SECONDS).isPresent(), "No retained message must be received");
        } finally {
            lateSubscriber.disconnect();
        }
    }
}

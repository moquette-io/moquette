package io.moquette.broker;

import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.moquette.broker.subscriptions.Subscription;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import org.assertj.core.api.Assertions;

import static io.moquette.BrokerConstants.*;
import static io.moquette.broker.Session.INFINITE_EXPIRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SessionTest {

    private static final String CLIENT_ID = "Subscriber";

    private EmbeddedChannel testChannel;
    private Session client;
    private SessionMessageQueue<SessionRegistry.EnqueuedMessage> queuedMessages;

    @BeforeEach
    public void setUp() {
        testChannel = new EmbeddedChannel();
        queuedMessages = new InMemoryQueue();
        final Clock clock = Clock.systemDefaultZone();
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID, MqttVersion.MQTT_3_1_1, INFINITE_EXPIRY, clock);
        client = new Session(data, true, queuedMessages, new Authorizator(new PermitAllAuthorizatorPolicy()));
        createConnection(client);
    }

    @Test
    public void testPubAckDrainMessagesRemainingInQueue() {
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS1To(client, destinationTopic, "Hello World!");
        // simulate a filling of inflight space and start pushing on queue
        for (int i = 0; i < 10; i++) {
            sendQoS1To(client, destinationTopic, "Hello World " + i + "!");
        }

        assertFalse(queuedMessages.isEmpty(), "Inflight zone must be full, and the 11th message must be queued");
        // Exercise
        client.pubAckReceived(1);

        // Verify
        assertTrue(queuedMessages.isEmpty(), "Messages should be drained");

        // release the rest, to avoid leaking buffers
        for (int i = 2; i <= 11; i++) {
            client.pubAckReceived(i);
        }
        client.closeImmediately();
        testChannel.close();
    }

    private ByteBuf sendQoS1To(Session client, Topic destinationTopic, String message) {
        final ByteBuf payload = ByteBufUtil.writeUtf8(UnpooledByteBufAllocator.DEFAULT, message);
        final SessionRegistry.PublishedMessage publishedMessage = new SessionRegistry.PublishedMessage(destinationTopic, MqttQoS.AT_LEAST_ONCE, payload, false, Instant.MAX);
        client.sendPublishOnSessionAtQos(publishedMessage);
        ReferenceCountUtil.release(payload);
        return payload;
    }

    @Test
    public void testFirstResendOfANotAckedMessage() throws InterruptedException {
        final Topic destinationTopic = new Topic("/a/b");
        ByteBuf payloadCreated = sendQoS1To(client, destinationTopic, "Message not ACK-ed at first send!");
        // verify the first time the message is sent
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed at first send!");

        // elapse the time to make the message eligible for resend
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);

        //trigger the resend for the timeout
        client.resendInflightNotAcked();

        // verify the first time the message is sent
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed at first send!");

        ReferenceCountUtil.release(payloadCreated);
    }

    @Test
    public void testSecondResendOfANotAckedMessage() throws InterruptedException {
        final Topic destinationTopic = new Topic("/a/b");
        ByteBuf payloadCreated = sendQoS1To(client, destinationTopic, "Message not ACK-ed at first send!");
        // verify the first time the message is sent
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed at first send!");

        // elapse the time to make the message eligible for resend
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);

        //trigger the resend for the timeout
        client.resendInflightNotAcked();

        // verify the first time the message is sent
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed at first send!");

        // simulate a not ACK for the resent
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);

        //trigger the resend for the timeout
        client.resendInflightNotAcked();

        // verify the first time the message is sent
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed at first send!");

        ReferenceCountUtil.release(payloadCreated);
    }

    @Test
    public void givenMqtt3SessionWithNotAckedMessageWhenReconnectsBeforeTheResendTimeoutThenTheMessageIsResent() {
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS1To(client, destinationTopic, "Message not ACK-ed before reconnection");
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Message not ACK-ed before reconnection");

        // the reconnection's resend, run on the same connection well before FLIGHT_BEFORE_RESEND_MS
        client.reconnectSession();

        // MQTT-4.4.0-1 every not acknowledged PUBLISH is resent on reconnection with the packet identifier of the
        // first delivery, MQTT-3.3.1-1 with the DUP flag
        final MqttPublishMessage resent = testChannel.flushOutbound().readOutbound();
        assertNotNull(resent, "The not acknowledged PUBLISH must be resent on reconnection");
        assertEquals("Message not ACK-ed before reconnection", DebugUtils.payload2Str(resent.payload()));
        assertTrue(resent.fixedHeader().isDup(), "A resent PUBLISH must have the DUP flag");
        assertEquals(1, resent.variableHeader().packetId(), "A resent PUBLISH keeps its packet identifier");
        ReferenceCountUtil.release(resent);

        // the PUBACK releases the message held by the inflight window
        client.pubAckReceived(1);
    }

    @Test
    public void givenMqtt3ReconnectionWhenTheResendTimeoutExpiresThenEachMessageIsResentOnce()
        throws InterruptedException {
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS1To(client, destinationTopic, "Hello World!");
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Hello World!");

        // the reconnection resends it, and its new resend timeout replaces the one of the first delivery
        client.reconnectSession();
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Hello World!");

        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);
        client.resendInflightNotAcked();
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Hello World!");
        testChannel.flushOutbound();
        ConnectionTestUtils.verifyNoPublishIsReceived(testChannel);

        client.pubAckReceived(1);
    }

    @Test
    public void givenEveryPacketIdentifierInFlightWhenAnotherMessageIsSentThenItWaitsInTheQueueForAFreeOne() {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final InMemoryQueue queue = new InMemoryQueue();
        final Session mqtt5Client = new Session(data, false, queue, new Authorizator(new PermitAllAuthorizatorPolicy()));
        // a send quota larger than the 65535 packet identifiers, as an MQTT5 client without a Receive Maximum gets
        final EmbeddedChannel channel = new EmbeddedChannel();
        final BrokerConfiguration brokerConfiguration = new BrokerConfiguration(true, false, false, NO_BUFFER_FLUSH);
        final MQTTConnection connection = new MQTTConnection(channel, brokerConfiguration, null, null, null);
        connection.assignSendQuota(new LimitedQuota(RECEIVE_MAXIMUM));
        mqtt5Client.markConnecting();
        mqtt5Client.bind(connection);
        mqtt5Client.completeConnection();
        final Topic destinationTopic = new Topic("/a/b");
        for (int i = 0; i < 65535; i++) {
            sendQoS1To(mqtt5Client, destinationTopic, "In flight");
            if (i % 100 == 0) {
                // keep the channel writable, else the messages would wait in the queue instead of going in flight
                channel.flushOutbound();
                channel.releaseOutbound();
            }
        }
        channel.flushOutbound();
        channel.releaseOutbound();
        assertTrue(queue.isEmpty(), "All the 65535 messages must be in flight");

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> sendQoS1To(mqtt5Client, destinationTopic, "Waits"),
            "Without a free packet identifier the message must not be sent");
        assertFalse(queue.isEmpty(), "The message waits in the queue");
        channel.flushOutbound();
        ConnectionTestUtils.verifyNoPublishIsReceived(channel);

        // an acknowledge frees an identifier, the waiting message takes it
        mqtt5Client.pubAckReceived(1);
        final MqttPublishMessage sent = channel.flushOutbound().readOutbound();
        assertNotNull(sent, "The waiting message is sent once an identifier is free");
        assertEquals("Waits", DebugUtils.payload2Str(sent.payload()));
        assertEquals(1, sent.variableHeader().packetId());
        ReferenceCountUtil.release(sent);
        mqtt5Client.cleanUp();
        channel.close();
    }

    @Test
    public void testRemoveSubscription() {
        client.addSubscriptions(Arrays.asList(new Subscription(CLIENT_ID, new Topic("topic/one"), MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE))));
        Assertions.assertThat(client.getSubscriptions()).hasSize(1);
        client.addSubscriptions(Arrays.asList(new Subscription(CLIENT_ID, new Topic("topic/one"), MqttSubscriptionOption.onlyFromQos(MqttQoS.EXACTLY_ONCE))));
        Assertions.assertThat(client.getSubscriptions()).hasSize(1);
        client.removeSubscription(new Topic("topic/one"));
        Assertions.assertThat(client.getSubscriptions()).isEmpty();
    }

    private void createConnection(Session client) {
        BrokerConfiguration brokerConfiguration = new BrokerConfiguration(true, false, false, NO_BUFFER_FLUSH);
        MQTTConnection mqttConnection = new MQTTConnection(testChannel, brokerConfiguration, null, null, null);
        mqttConnection.assignSendQuota(new LimitedQuota(INFLIGHT_WINDOW_SIZE));
        client.markConnecting();
        client.bind(mqttConnection);
        client.completeConnection();
    }
}

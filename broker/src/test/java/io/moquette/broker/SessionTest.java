package io.moquette.broker;

import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.moquette.broker.subscriptions.Subscription;

import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import org.assertj.core.api.Assertions;

import static io.moquette.BrokerConstants.*;
import static io.moquette.broker.Session.INFINITE_EXPIRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
    public void testPubRelIsSentWhenChannelIsNotWritable() {
        final ControllableWritableEmbeddedChannel channel = new ControllableWritableEmbeddedChannel();
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(
            CLIENT_ID, MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final Session mqtt5Client = new Session(
            data, true, new InMemoryQueue(), new Authorizator(new PermitAllAuthorizatorPolicy()));
        final MQTTConnection mqtt5Connection = new MQTTConnection(
            channel, new BrokerConfiguration(true, false, NO_BUFFER_FLUSH), null, null, null);
        mqtt5Connection.assignSendQuota(new LimitedQuota(INFLIGHT_WINDOW_SIZE));
        mqtt5Client.markConnecting();
        mqtt5Client.bind(mqtt5Connection);
        mqtt5Client.completeConnection();

        final Topic destinationTopic = new Topic("/a/b");
        final ByteBuf payload = ByteBufUtil.writeUtf8(UnpooledByteBufAllocator.DEFAULT, "QoS 2 message");
        final SessionRegistry.PublishedMessage publishedMessage = new SessionRegistry.PublishedMessage(
            destinationTopic, MqttQoS.EXACTLY_ONCE, payload, false, Instant.MAX);
        mqtt5Client.sendPublishOnSessionAtQos(publishedMessage);
        ReferenceCountUtil.release(payload);

        final MqttPublishMessage publish = channel.flushOutbound().readOutbound();
        assertNotNull(publish, "QoS 2 publish must be written while the channel is writable");
        final int packetId = publish.variableHeader().packetId();
        ReferenceCountUtil.release(publish);

        channel.setWritable(false);
        mqtt5Client.processPubRec(packetId);

        final MqttMessage pubRel = channel.flushOutbound().readOutbound();
        assertNotNull(pubRel, "PUBREL must be written even when the channel is not writable");
        assertEquals(MqttMessageType.PUBREL, pubRel.fixedHeader().messageType());
        assertEquals(packetId, ((MqttMessageIdVariableHeader) pubRel.variableHeader()).messageId());

        channel.setWritable(true);
        mqtt5Client.processPubComp(packetId);
        assertEquals(INFLIGHT_WINDOW_SIZE, mqtt5Connection.sendQuota().availableSlots());
        mqtt5Client.closeImmediately();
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
        BrokerConfiguration brokerConfiguration = new BrokerConfiguration(true, false, NO_BUFFER_FLUSH);
        MQTTConnection mqttConnection = new MQTTConnection(testChannel, brokerConfiguration, null, null, null);
        mqttConnection.assignSendQuota(new LimitedQuota(INFLIGHT_WINDOW_SIZE));
        client.markConnecting();
        client.bind(mqttConnection);
        client.completeConnection();
    }

    private static final class ControllableWritableEmbeddedChannel extends EmbeddedChannel {

        private volatile boolean writable = true;

        @Override
        public boolean isWritable() {
            return writable;
        }

        void setWritable(boolean writable) {
            this.writable = writable;
        }
    }
}

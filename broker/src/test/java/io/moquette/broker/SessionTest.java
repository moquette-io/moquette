package io.moquette.broker;

import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.moquette.broker.subscriptions.Subscription;

import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.assertj.core.api.Assertions;

import static io.moquette.BrokerConstants.*;
import static io.moquette.broker.Session.INFINITE_EXPIRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test
    public void givenAnExpiredMessageInTheQueueWhenTheQueueIsDrainedThenItIsDroppedAndTheFollowingAreSent() {
        final Topic destinationTopic = new Topic("/a/b");
        // fill the inflight zone, so that the next messages are queued
        for (int i = 0; i < INFLIGHT_WINDOW_SIZE; i++) {
            sendQoS1To(client, destinationTopic, "Hello World " + i + "!");
        }
        final Instant expiry = Instant.now().plusMillis(500);
        ByteBuf expiringPayload = sendQoS1To(client, destinationTopic, "Expiring while queued", expiry);
        // it must expire while in the queue, not before: else it's dropped on enqueue and the drain is not exercised
        assertFalse(queuedMessages.isEmpty(), "The expiring message must be queued before it expires");
        assertEquals(1, expiringPayload.refCnt(), "The queued message must be retained by the queue");
        // the message expiry is read from the wall clock
        Awaitility.await().atMost(2, TimeUnit.SECONDS).until(() -> Instant.now().isAfter(expiry));
        sendQoS1To(client, destinationTopic, "Still valid");

        // Exercise
        client.pubAckReceived(1);

        // Verify
        assertTrue(queuedMessages.isEmpty(), "The expired message must not stop the drain of the queue");
        assertEquals(0, expiringPayload.refCnt(), "The expired message must be released");

        // release the rest, to avoid leaking buffers
        for (int i = 2; i <= INFLIGHT_WINDOW_SIZE + 1; i++) {
            client.pubAckReceived(i);
        }
        client.closeImmediately();
        testChannel.close();
    }

    private ByteBuf sendQoS1To(Session client, Topic destinationTopic, String message) {
        return sendQoS1To(client, destinationTopic, message, Instant.MAX);
    }

    private ByteBuf sendQoS1To(Session client, Topic destinationTopic, String message, Instant messageExpiry) {
        final ByteBuf payload = ByteBufUtil.writeUtf8(UnpooledByteBufAllocator.DEFAULT, message);
        final SessionRegistry.PublishedMessage publishedMessage = new SessionRegistry.PublishedMessage(destinationTopic, MqttQoS.AT_LEAST_ONCE, payload, false, messageExpiry);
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

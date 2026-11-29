package io.moquette.broker;

import io.moquette.broker.security.IAuthorizatorPolicy;
import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.assertj.core.api.Assertions;

import static io.moquette.BrokerConstants.*;
import static io.moquette.broker.Session.INFINITE_EXPIRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SessionTest {

    private static final String CLIENT_ID = "Subscriber";

    private EmbeddedChannel testChannel;
    private Session client;
    private SessionMessageQueue<SessionRegistry.EnqueuedMessage> queuedMessages;
    private LimitedQuota sendQuota;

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
    public void givenFullInflightWindowWhenTheResendTimeoutExpiresThenAllAreResentInTheSlotsTheyHold()
        throws InterruptedException {
        final Topic destinationTopic = new Topic("/a/b");
        for (int i = 0; i < INFLIGHT_WINDOW_SIZE; i++) {
            sendQoS1To(client, destinationTopic, "Hello World " + i + "!");
            ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(),
                "Hello World " + i + "!");
        }
        assertEquals(0, sendQuota.availableSlots());

        // elapse the time to make all the messages eligible for resend, on the connection that sent them
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> client.resendInflightNotAcked(),
            "The resend must not loop");
        for (int i = 0; i < INFLIGHT_WINDOW_SIZE; i++) {
            ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(),
                "Hello World " + i + "!");
        }

        // each acknowledge gives back the one slot its message took
        for (int i = 1; i <= INFLIGHT_WINDOW_SIZE; i++) {
            client.pubAckReceived(i);
        }
        assertEquals(INFLIGHT_WINDOW_SIZE, sendQuota.availableSlots(), "The send quota must be whole again");
        client.closeImmediately();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenMqtt5ResendSplitByTheSendQuotaWhenPubRecFreesNoSlotThenTheResendWaitsForAnAck() {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final Session mqtt5Client = new Session(data, false, new InMemoryQueue(),
            new Authorizator(new PermitAllAuthorizatorPolicy()));
        createConnection(mqtt5Client);
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS2To(mqtt5Client, destinationTopic, "First");
        sendQoS2To(mqtt5Client, destinationTopic, "Second");
        mqtt5Client.disconnect();

        // the client reconnects with a Receive Maximum of 1: the two in flight are resent one at a time
        final EmbeddedChannel reconnectedChannel = reconnect(mqtt5Client, new LimitedQuota(1));
        ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, destinationTopic.toString(), "First");

        // PUBREC doesn't free the slot, PUBCOMP will
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> mqtt5Client.processPubRec(1),
            "With no send slot available the resend must wait for an acknowledge");
        reconnectedChannel.flushOutbound();
        final MqttMessage pubRel = reconnectedChannel.readOutbound();
        assertTrue(pubRel != null && pubRel.fixedHeader().messageType() == MqttMessageType.PUBREL,
            "PUBREL expected");
        ConnectionTestUtils.verifyNoPublishIsReceived(reconnectedChannel);

        mqtt5Client.cleanUp();
        reconnectedChannel.close();
        reconnectedChannel.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenMqtt5ResendSplitByTheSendQuotaWhenPubCompFreesTheSlotThenTheResendContinues() {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final Session mqtt5Client = new Session(data, false, new InMemoryQueue(),
            new Authorizator(new PermitAllAuthorizatorPolicy()));
        createConnection(mqtt5Client);
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS2To(mqtt5Client, destinationTopic, "First");
        // the first is in its second step: a PUBREL is to be resent, then the second PUBLISH
        mqtt5Client.processPubRec(1);
        sendQoS2To(mqtt5Client, destinationTopic, "Second");
        mqtt5Client.disconnect();

        // the client reconnects with a Receive Maximum of 1: the PUBREL takes the only slot
        final EmbeddedChannel reconnectedChannel = reconnect(mqtt5Client, new LimitedQuota(1));
        reconnectedChannel.flushOutbound();
        final MqttMessage pubRel = reconnectedChannel.readOutbound();
        assertTrue(pubRel != null && pubRel.fixedHeader().messageType() == MqttMessageType.PUBREL,
            "PUBREL expected");
        ConnectionTestUtils.verifyNoPublishIsReceived(reconnectedChannel);

        // PUBCOMP frees the slot: the resend continues with the second
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> mqtt5Client.processPubComp(1),
            "PUBCOMP must continue the resend");
        ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, destinationTopic.toString(), "Second");

        mqtt5Client.cleanUp();
        reconnectedChannel.close();
        reconnectedChannel.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenMqtt3ReconnectionBeforeTheResendTimeoutWhenTheTimerResendsThenEachMessageTakesANewSlot()
        throws InterruptedException {
        final Topic destinationTopic = new Topic("/a/b");
        for (int i = 0; i < 3; i++) {
            sendQoS1To(client, destinationTopic, "Hello World " + i + "!");
            ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(),
                "Hello World " + i + "!");
        }
        client.disconnect();

        // reconnected before the resend timeouts expire
        final LimitedQuota reconnectedQuota = new LimitedQuota(INFLIGHT_WINDOW_SIZE);
        final EmbeddedChannel reconnectedChannel = reconnect(client, reconnectedQuota);

        // the timer resends them on the new connection, where none of them holds a slot yet
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);
        client.resendInflightNotAcked();
        for (int i = 0; i < 3; i++) {
            ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, destinationTopic.toString(),
                "Hello World " + i + "!");
        }
        assertEquals(INFLIGHT_WINDOW_SIZE - 3, reconnectedQuota.availableSlots());

        for (int i = 1; i <= 3; i++) {
            client.pubAckReceived(i);
        }
        assertEquals(INFLIGHT_WINDOW_SIZE, reconnectedQuota.availableSlots(), "The send quota must be whole again");
        client.closeImmediately();
        reconnectedChannel.close();
        reconnectedChannel.releaseOutbound();
    }

    @Test
    public void givenResendSplitByTheSendQuotaWhenTheClientReconnectsAgainThenTheResendStartsOver() {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final Session mqtt5Client = new Session(data, false, new InMemoryQueue(),
            new Authorizator(new PermitAllAuthorizatorPolicy()));
        createConnection(mqtt5Client);
        final Topic destinationTopic = new Topic("/a/b");
        for (int i = 0; i < 3; i++) {
            sendQoS1To(mqtt5Client, destinationTopic, "Hello World " + i + "!");
        }
        mqtt5Client.disconnect();

        // a Receive Maximum of 1: only the first is resent, then this connection is lost too
        final EmbeddedChannel firstReconnection = reconnect(mqtt5Client, new LimitedQuota(1));
        ConnectionTestUtils.verifyReceivePublish(firstReconnection, destinationTopic.toString(), "Hello World 0!");
        ConnectionTestUtils.verifyNoPublishIsReceived(firstReconnection);
        mqtt5Client.disconnect();
        firstReconnection.close();
        firstReconnection.releaseOutbound();

        // the next connection gets all three again, in their slots of its own quota
        final LimitedQuota quota = new LimitedQuota(INFLIGHT_WINDOW_SIZE);
        final EmbeddedChannel secondReconnection = reconnect(mqtt5Client, quota);
        for (int i = 0; i < 3; i++) {
            ConnectionTestUtils.verifyReceivePublish(secondReconnection, destinationTopic.toString(),
                "Hello World " + i + "!");
        }
        for (int i = 1; i <= 3; i++) {
            mqtt5Client.pubAckReceived(i);
        }
        assertEquals(INFLIGHT_WINDOW_SIZE, quota.availableSlots(), "The send quota must be whole again");
        mqtt5Client.cleanUp();
        secondReconnection.close();
        secondReconnection.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenMqtt3ResendSplitByTheSendQuotaWhenTheClientReconnectsAgainThenTheUnreachedAreResentAtOnce()
        throws InterruptedException {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_3_1_1, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final Session mqtt3Client = new Session(data, false, new InMemoryQueue(),
            new Authorizator(new PermitAllAuthorizatorPolicy()));
        createConnection(mqtt3Client);
        final Topic destinationTopic = new Topic("/a/b");
        for (int i = 0; i < 3; i++) {
            sendQoS1To(mqtt3Client, destinationTopic, "Hello World " + i + "!");
        }
        mqtt3Client.disconnect();

        // the resend timeouts expire, then a reconnection with a send quota of 1 resends only the first, and is
        // lost too
        Thread.sleep(FLIGHT_BEFORE_RESEND_MS + 1_000);
        final EmbeddedChannel firstReconnection = reconnect(mqtt3Client, new LimitedQuota(1));
        ConnectionTestUtils.verifyReceivePublish(firstReconnection, destinationTopic.toString(), "Hello World 0!");
        mqtt3Client.disconnect();
        firstReconnection.close();
        firstReconnection.releaseOutbound();

        // the two the split resend didn't reach are resent on the next connection without waiting for a timeout
        final LimitedQuota quota = new LimitedQuota(INFLIGHT_WINDOW_SIZE);
        final EmbeddedChannel secondReconnection = reconnect(mqtt3Client, quota);
        final List<String> resent = new ArrayList<>();
        secondReconnection.flushOutbound();
        for (MqttPublishMessage msg; (msg = secondReconnection.readOutbound()) != null; ) {
            resent.add(DebugUtils.payload2Str(msg.payload()));
            ReferenceCountUtil.release(msg);
        }
        Assertions.assertThat(resent).contains("Hello World 1!", "Hello World 2!");
        for (int i = 1; i <= 3; i++) {
            mqtt3Client.pubAckReceived(i);
        }
        assertEquals(INFLIGHT_WINDOW_SIZE, quota.availableSlots(), "The send quota must be whole again");
        mqtt3Client.cleanUp();
        secondReconnection.close();
        secondReconnection.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenQoS2InItsSecondStepWhenADuplicatePubRecArrivesThenThePubRelIsSentAgain() {
        final Topic destinationTopic = new Topic("/a/b");
        sendQoS2To(client, destinationTopic, "Hello World!");
        ConnectionTestUtils.verifyReceivePublish(testChannel, destinationTopic.toString(), "Hello World!");

        // the client answers PUBREC to the PUBLISH and to a DUP resend of it that crossed the first PUBREC
        client.processPubRec(1);
        client.processPubRec(1);
        testChannel.flushOutbound();
        for (int i = 0; i < 2; i++) {
            final MqttMessage pubRel = testChannel.readOutbound();
            assertTrue(pubRel != null && pubRel.fixedHeader().messageType() == MqttMessageType.PUBREL,
                "Each PUBREC must be answered with a PUBREL");
        }

        // the flow is still in flight: its PUBCOMP gives the send slot back
        client.processPubComp(1);
        assertEquals(INFLIGHT_WINDOW_SIZE, sendQuota.availableSlots(), "The send quota must be whole again");
        client.closeImmediately();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenResendSplitByTheSendQuotaWhenAWholePartitionIsDroppedThenTheResendGoesOn() {
        final AtomicBoolean secretReadable = new AtomicBoolean(true);
        final Session mqtt5Client = mqtt5SessionReading(secretReadable);
        createConnection(mqtt5Client);
        sendQoS1To(mqtt5Client, new Topic("/secret"), "Secret");
        sendQoS1To(mqtt5Client, new Topic("/a/b"), "Public");
        mqtt5Client.disconnect();

        // the principal lost the read permission on the first message's topic, and reconnects with a Receive
        // Maximum of 1: the first partition is dropped entirely, no acknowledge will come to continue
        secretReadable.set(false);
        final EmbeddedChannel reconnectedChannel = reconnect(mqtt5Client, new LimitedQuota(1));

        ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, "/a/b", "Public");
        mqtt5Client.cleanUp();
        reconnectedChannel.close();
        reconnectedChannel.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    @Test
    public void givenResendContinuedByAnAckWhenTheLastPartitionIsDroppedThenTheQueueIsDrained() {
        final AtomicBoolean secretReadable = new AtomicBoolean(true);
        final Session mqtt5Client = mqtt5SessionReading(secretReadable);
        createConnection(mqtt5Client);
        sendQoS1To(mqtt5Client, new Topic("/a/b"), "Public");
        sendQoS1To(mqtt5Client, new Topic("/secret"), "Secret");
        mqtt5Client.disconnect();
        // queued while the client is away
        sendQoS1To(mqtt5Client, new Topic("/a/b"), "Queued");

        // reconnected with a Receive Maximum of 1: the first is resent, the rest waits for its PUBACK
        secretReadable.set(false);
        final EmbeddedChannel reconnectedChannel = reconnect(mqtt5Client, new LimitedQuota(1));
        ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, "/a/b", "Public");
        ConnectionTestUtils.verifyNoPublishIsReceived(reconnectedChannel);

        // the PUBACK continues with the last partition, which is dropped: no acknowledge will come to drain
        // the queue, so the resend drains it
        mqtt5Client.pubAckReceived(1);
        ConnectionTestUtils.verifyReceivePublish(reconnectedChannel, "/a/b", "Queued");
        mqtt5Client.cleanUp();
        reconnectedChannel.close();
        reconnectedChannel.releaseOutbound();
        testChannel.close();
        testChannel.releaseOutbound();
    }

    private static Session mqtt5SessionReading(AtomicBoolean secretReadable) {
        final ISessionsRepository.SessionData data = new ISessionsRepository.SessionData(CLIENT_ID,
            MqttVersion.MQTT_5, INFINITE_EXPIRY, Clock.systemDefaultZone());
        final IAuthorizatorPolicy secretOnlyWhileReadable = new IAuthorizatorPolicy() {
            @Override
            public boolean canWrite(Topic topic, String user, String client) {
                return true;
            }

            @Override
            public boolean canRead(Topic topic, String user, String client) {
                return !topic.toString().equals("/secret") || secretReadable.get();
            }
        };
        return new Session(data, false, new InMemoryQueue(), new Authorizator(secretOnlyWhileReadable));
    }

    private static EmbeddedChannel reconnect(Session session, LimitedQuota sendQuota) {
        final EmbeddedChannel reconnectedChannel = new EmbeddedChannel();
        final BrokerConfiguration brokerConfiguration = new BrokerConfiguration(true, false, false, NO_BUFFER_FLUSH);
        final MQTTConnection reconnected = new MQTTConnection(reconnectedChannel, brokerConfiguration, null, null,
            null);
        reconnected.assignSendQuota(sendQuota);
        session.markConnecting();
        session.bind(reconnected);
        session.completeConnection();
        session.reconnectSession();
        return reconnectedChannel;
    }

    private void sendQoS2To(Session client, Topic destinationTopic, String message) {
        final ByteBuf payload = ByteBufUtil.writeUtf8(UnpooledByteBufAllocator.DEFAULT, message);
        final SessionRegistry.PublishedMessage publishedMessage = new SessionRegistry.PublishedMessage(destinationTopic,
            MqttQoS.EXACTLY_ONCE, payload, false, Instant.MAX);
        client.sendPublishOnSessionAtQos(publishedMessage);
        ReferenceCountUtil.release(payload);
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
        sendQuota = new LimitedQuota(INFLIGHT_WINDOW_SIZE);
        mqttConnection.assignSendQuota(sendQuota);
        client.markConnecting();
        client.bind(mqttConnection);
        client.completeConnection();
    }
}

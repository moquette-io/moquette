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

package io.moquette.broker;

import io.moquette.broker.config.Settings;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.broker.security.IAuthorizatorPolicy;
import io.moquette.broker.subscriptions.CTrieSubscriptionDirectory;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.broker.subscriptions.Topic;
import io.moquette.metrics.MetricsProvider;
import io.moquette.metrics.MetricsProviderNull;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.broker.PostOfficePublishTest.ALLOW_ANONYMOUS_AND_ZERO_BYTES_CLID;
import static io.moquette.broker.PostOfficePublishTest.ALLOW_ANONYMOUS_AND_ZERO_BYTES_CLID_BS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the check of the write authorization of the publisher of a retained message, when the retained message is
 * delivered to a new subscriber, controlled by the check_retain_source setting.
 */
public class PostOfficeRetainedSourceCheckTest {

    private static final String PUBLISHER_ID = "Publisher";
    private static final String PUBLISHER_USER = "alice";
    private static final String SUBSCRIBER_ID = "Subscriber";
    private static final String TOPIC = "secret/retained/test";
    private static final String PAYLOAD = "top secret";

    /** Policy that permits everything except write for the clientIds in deniedWriters. */
    private static class RevocablePolicy implements IAuthorizatorPolicy {
        private final Set<String> deniedWriters = ConcurrentHashMap.newKeySet();
        private volatile String lastWriteCheckUser = "<never called>";
        private volatile String lastWriteCheckClient = "<never called>";

        void revokeWrite(String clientId) {
            deniedWriters.add(clientId);
        }

        @Override
        public boolean canWrite(Topic topic, String user, String client) {
            lastWriteCheckUser = user;
            lastWriteCheckClient = client;
            return !deniedWriters.contains(client);
        }

        @Override
        public boolean canRead(Topic topic, String user, String client) {
            return true;
        }
    }

    private final RevocablePolicy policy = new RevocablePolicy();
    private final IAuthenticator acceptAll = (clientId, username, password) -> true;

    private ScheduledExecutorService scheduler;
    private ISubscriptionsDirectory subscriptions;
    private MemoryRetainedRepository retainedRepository;
    private SessionRegistry sessionRegistry;
    private SessionEventLoopGroup loopsGroup;
    private ISessionsRepository sessionsRepository;
    private PostOffice sut;

    @BeforeEach
    public void setUp() {
        scheduler = Executors.newScheduledThreadPool(1);
        subscriptions = new CTrieSubscriptionDirectory();
        subscriptions.init(new MemorySubscriptionsRepository());
        retainedRepository = new MemoryRetainedRepository();
        final MetricsProvider mp = new MetricsProviderNull();
        final Authorizator authorizator = new Authorizator(policy);
        loopsGroup = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        sessionsRepository = memorySessionsRepository();
        sessionRegistry = new SessionRegistry(subscriptions, sessionsRepository, new MemoryQueueRepository(),
            authorizator, scheduler, loopsGroup, mp);
        sutWithCheckRetainSource(true);
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    private void sutWithCheckRetainSource(boolean checkRetainSource) {
        final MetricsProvider mp = new MetricsProviderNull();
        sut = new PostOffice(subscriptions, retainedRepository, sessionRegistry, sessionsRepository,
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, new Authorizator(policy), loopsGroup,
            Clock.systemDefaultZone(), MqttQoS.EXACTLY_ONCE, mp, checkRetainSource);
    }

    private MQTTConnection connect(String clientId, EmbeddedChannel channel) throws ExecutionException, InterruptedException {
        final MQTTConnection connection = new MQTTConnection(channel, ALLOW_ANONYMOUS_AND_ZERO_BYTES_CLID, acceptAll,
            sessionRegistry, sut, ALLOW_ANONYMOUS_AND_ZERO_BYTES_CLID_BS);
        connection.processConnect(ConnectionTestUtils.buildConnect(clientId)).completableFuture().get();
        ConnectionTestUtils.assertConnectAccepted(channel);
        return connection;
    }

    private MqttPublishMessage retainedPublish() {
        final ByteBuf payload = Unpooled.copiedBuffer(PAYLOAD, StandardCharsets.UTF_8);
        return MqttMessageBuilders.publish()
            .payload(payload)
            .qos(MqttQoS.AT_LEAST_ONCE)
            .retained(true)
            .topicName(TOPIC)
            .build();
    }

    private void publishRetainedAsAlice() throws ExecutionException, InterruptedException {
        final MQTTConnection publisher = connect(PUBLISHER_ID, new EmbeddedChannel());
        sut.receivedPublishQos1(publisher, PUBLISHER_USER, 1, retainedPublish(), Instant.MAX);
    }

    /** Connects a new subscriber to the retained topic and returns its channel to inspect what's delivered. */
    private EmbeddedChannel subscribeNewClient() throws ExecutionException, InterruptedException {
        final EmbeddedChannel subChannel = new EmbeddedChannel();
        final MQTTConnection subConn = connect(SUBSCRIBER_ID, subChannel);
        final MqttSubscribeMessage subscribe = MqttMessageBuilders.subscribe()
            .addSubscription(MqttQoS.AT_MOST_ONCE, TOPIC)
            .messageId(1)
            .build();
        sut.subscribeClientToTopics(subscribe, SUBSCRIBER_ID, null, subConn);
        // consume the SUBACK
        subChannel.readOutbound();
        return subChannel;
    }

    private static void verifyRetainedDelivered(EmbeddedChannel subChannel) {
        ConnectionTestUtils.verifyReceiveRetainedPublish(subChannel, TOPIC, PAYLOAD, MqttQoS.AT_MOST_ONCE);
    }

    private static void verifyRetainedNotDelivered(EmbeddedChannel subChannel) {
        ConnectionTestUtils.verifyNoPublishIsReceived(subChannel.flushOutbound());
    }

    @Test
    public void sourceIdentityIsStoredWithRetainedMessageWhenCheckIsEnabled() throws Exception {
        publishRetainedAsAlice();

        final Collection<RetainedMessage> retained = retainedRepository.retainedOnTopic(TOPIC);
        assertEquals(1, retained.size());
        assertEquals(SourceIdentity.of(PUBLISHER_ID, PUBLISHER_USER), retained.iterator().next().getSource().get());
    }

    @Test
    public void sourceIdentityIsNotStoredWhenCheckIsDisabled() throws Exception {
        sutWithCheckRetainSource(false);

        publishRetainedAsAlice();

        final Collection<RetainedMessage> retained = retainedRepository.retainedOnTopic(TOPIC);
        assertEquals(1, retained.size());
        assertFalse(retained.iterator().next().getSource().isPresent(),
            "Publisher identity mustn't be stored when it's never used");
    }

    @Test
    public void retainedMessageIsDeliveredIfPublisherCanStillWrite() throws Exception {
        publishRetainedAsAlice();

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedDelivered(subChannel);
    }

    @Test
    public void aclIsReappliedWithStoredSourceIdentityOnDelivery() throws Exception {
        publishRetainedAsAlice();

        subscribeNewClient();

        assertEquals(PUBLISHER_USER, policy.lastWriteCheckUser, "ACL must be checked with the publisher's username");
        assertEquals(PUBLISHER_ID, policy.lastWriteCheckClient, "ACL must be checked with the publisher's clientId");
    }

    @Test
    public void retainedMessageIsNotDeliveredIfPublisherLostWriteAccess() throws Exception {
        publishRetainedAsAlice();
        policy.revokeWrite(PUBLISHER_ID);

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedNotDelivered(subChannel);
    }

    @Test
    public void retainedMessageIsDeliveredDespiteRevokedPublisherIfCheckIsDisabled() throws Exception {
        sutWithCheckRetainSource(false);
        publishRetainedAsAlice();
        policy.revokeWrite(PUBLISHER_ID);

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedDelivered(subChannel);
    }

    @Test
    public void retainedMessageWithoutSourceIsNotDeliveredIfCheckIsEnabled() throws Exception {
        // e.g. stored by a previous version or while the check was disabled, can't verify the publisher
        retainedRepository.retainWithoutSourceIdentity(new Topic(TOPIC), retainedPublish());

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedNotDelivered(subChannel);
    }

    @Test
    public void retainedMessageFromInternalPublishIsDeliveredEvenIfNobodyCanWrite() throws Exception {
        // internal publish by the embedding application is not subject to ACL
        sut.internalPublish(retainedPublish());
        policy.revokeWrite(PUBLISHER_ID);
        policy.revokeWrite("internal_publisher");

        final Collection<RetainedMessage> retained = retainedRepository.retainedOnTopic(TOPIC);
        assertTrue(retained.iterator().next().getSource().get().isInternal());

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedDelivered(subChannel);
    }

    @Test
    public void clientUsingTheInternalPublisherClientIdIsStillSubjectToAcl() throws Exception {
        final MQTTConnection forger = connect("internal_publisher", new EmbeddedChannel());
        sut.receivedPublishQos1(forger, PUBLISHER_USER, 1, retainedPublish(), Instant.MAX);
        policy.revokeWrite("internal_publisher");

        final EmbeddedChannel subChannel = subscribeNewClient();

        verifyRetainedNotDelivered(subChannel);
    }
}

/*
 * Copyright (c) 2012-2018 The original author or authors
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

import io.moquette.BrokerConstants;
import io.moquette.persistence.EnqueuedMessageValueType;
import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.CTrieSubscriptionDirectory;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.broker.subscriptions.ShareName;
import io.moquette.broker.subscriptions.Subscription;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.broker.subscriptions.Topic;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.awaitility.Awaitility;
import org.h2.mvstore.MVMap;
import org.h2.mvstore.MVStore;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.NettyChannelAssertions.assertEqualsConnAck;

import io.moquette.metrics.MetricsProvider;
import io.moquette.metrics.MetricsProviderNull;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_ACCEPTED;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.assertj.core.api.Assertions.assertThat;

public class SessionRegistryTest {

    public static final boolean ANY_BOOLEAN = false;
    private static final Logger LOG = LoggerFactory.getLogger(SessionRegistryTest.class);
    static final String FAKE_CLIENT_ID = "FAKE_123";
    static final String TEST_USER = "fakeuser";
    static final String TEST_PWD = "fakepwd";
    public static final int GLOBAL_SESSION_EXPIRY_SECONDS = 100 * 24 * 60 * 60; // 100 days

    private MQTTConnection connection;
    private EmbeddedChannel channel;
    protected SessionRegistry sut;
    protected MqttMessageBuilders.ConnectBuilder connMsg;
    private static final BrokerConfiguration ALLOW_ANONYMOUS_AND_ZEROBYTE_CLIENT_ID =
        new BrokerConfiguration(true, true, NO_BUFFER_FLUSH);
    private MemoryQueueRepository queueRepository;
    private ScheduledExecutorService scheduler;
    private final Clock pointInTimeFixedClock = Clock.fixed(Instant.parse("2023-03-26T18:09:30.00Z"), ZoneId.of("Europe/Rome"));
    protected ForwardableClock slidingClock = new ForwardableClock(pointInTimeFixedClock);
    protected ISessionsRepository sessionRepository;
    private ISubscriptionsDirectory subscriptions;

    @BeforeEach
    public void setUp() {
        connMsg = MqttMessageBuilders.connect().protocolVersion(MqttVersion.MQTT_3_1).cleanSession(true);

        scheduler = Executors.newScheduledThreadPool(1);

        createMQTTConnection(ALLOW_ANONYMOUS_AND_ZEROBYTE_CLIENT_ID);
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    private void createMQTTConnection(BrokerConfiguration config) {
        channel = new EmbeddedChannel();
        connection = createMQTTConnection(config, channel);
    }

    private MQTTConnection createMQTTConnection(BrokerConfiguration config, Channel channel) {
        IAuthenticator mockAuthenticator = new MockAuthenticator(singleton(FAKE_CLIENT_ID),
                                                                 singletonMap(TEST_USER, TEST_PWD));

        subscriptions = new CTrieSubscriptionDirectory();
        ISubscriptionsRepository subscriptionsRepository = new MemorySubscriptionsRepository();
        subscriptions.init(subscriptionsRepository);
        queueRepository = new MemoryQueueRepository();

        final MetricsProvider mp = new MetricsProviderNull();
        final PermitAllAuthorizatorPolicy authorizatorPolicy = new PermitAllAuthorizatorPolicy();
        final Authorizator permitAll = new Authorizator(authorizatorPolicy);
        final SessionEventLoopGroup loopsGroup = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        sessionRepository = memorySessionsRepository();
        sut = new SessionRegistry(subscriptions, sessionRepository, queueRepository, permitAll, scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loopsGroup, mp);
        final PostOffice postOffice = new PostOffice(subscriptions,
            new MemoryRetainedRepository(), sut, sessionRepository, ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp);
        return new MQTTConnection(channel, config, mockAuthenticator, sut, postOffice);
    }

    @Test
    public void testConnAckContainsSessionPresentFlag() {
        LOG.info("testConnAckContainsSessionPresentFlag invoked");
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
                                        .protocolVersion(MqttVersion.MQTT_3_1_1)
                                        .build();
        NettyUtils.clientID(channel, FAKE_CLIENT_ID);
        NettyUtils.cleanSession(channel, false);

        // Connect a first time
        final SessionRegistry.SessionCreationResult res = sut.createOrReopenSession(msg, FAKE_CLIENT_ID, connection.getUsername());
        // disconnect
        res.session.disconnect();
//        sut.disconnect(FAKE_CLIENT_ID);

        // Exercise, reconnect
        EmbeddedChannel anotherChannel = new EmbeddedChannel();
        MQTTConnection anotherConnection = createMQTTConnection(ALLOW_ANONYMOUS_AND_ZEROBYTE_CLIENT_ID, anotherChannel);
        final SessionRegistry.SessionCreationResult result = sut.createOrReopenSession(msg, FAKE_CLIENT_ID, anotherConnection.getUsername());

        // Verify
        assertEquals(SessionRegistry.CreationModeEnum.CREATED_CLEAN_NEW, result.mode);
        assertTrue(anotherChannel.isOpen(), "Connection is accepted and therefore should remain open");
    }

    @Test
    public void connectWithCleanSessionUpdateClientSession() throws ExecutionException, InterruptedException {
        LOG.info("connectWithCleanSessionUpdateClientSession");
        // first connect with clean session true
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).cleanSession(true).build();
        connection.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
        connection.processDisconnect(null).completableFuture().get();
        assertFalse(channel.isOpen());

        // second connect with clean session false
        EmbeddedChannel anotherChannel = new EmbeddedChannel();
        MQTTConnection anotherConnection = createMQTTConnection(ALLOW_ANONYMOUS_AND_ZEROBYTE_CLIENT_ID,
                                                                anotherChannel);
        MqttConnectMessage secondConnMsg = MqttMessageBuilders.connect()
            .clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_3_1)
            .build();

        anotherConnection.processConnect(secondConnMsg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, anotherChannel.readOutbound());

        // Verify client session is clean false
        Session session = sut.retrieve(FAKE_CLIENT_ID);
        assertFalse(session.isClean());
    }

    @Test
    public void testDropSessionWithNullClientId() {
        assertFalse(sut.dropSession(null, ANY_BOOLEAN), "Can't be successful when null clientId is passed");
    }

    @Test
    public void testDropSessionWithNotExistingClientId() {
        assertFalse(sut.dropSession(FAKE_CLIENT_ID, ANY_BOOLEAN), "Can't be successful when non existing clientId is passed");
    }

    @Test
    public void testListConnectedClientsWithNonIpRemoteAddress()
            throws ExecutionException, InterruptedException {
        SocketAddress nonIpRemoteAddress = new SocketAddress() {};
        EmbeddedChannel nonIpChannel = new EmbeddedChannel() {
            @Override
            public SocketAddress remoteAddress() {
                return nonIpRemoteAddress;
            }
        };
        MQTTConnection nonIpConnection =
                createMQTTConnection(ALLOW_ANONYMOUS_AND_ZEROBYTE_CLIENT_ID, nonIpChannel);
        MqttConnectMessage msg =
                connMsg.clientId(FAKE_CLIENT_ID).protocolVersion(MqttVersion.MQTT_3_1_1).build();

        nonIpConnection.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, nonIpChannel.readOutbound());

        assertTrue(sut.listConnectedClients().isEmpty());
    }

    @Test
    public void testDropSessionToForceClosingConnectedSessionWithoutCleaning() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .build();
        connection.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());

        // Exercise
        assertTrue(sut.dropSession(FAKE_CLIENT_ID, false), "Operation must have successfully terminated");

        // Verify
        final Session stillStoredSession = sut.retrieve(FAKE_CLIENT_ID);
        assertTrue(stillStoredSession.disconnected(), "session is still present and disconnected");
    }

    @Test
    public void testDropSessionToForceClosingConnectedSessionWithCleaning() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .build();
        connection.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());

        // Exercise
        assertTrue(sut.dropSession(FAKE_CLIENT_ID, true), "Operation must have successfully terminated");

        // Verify
        assertNull(sut.retrieve(FAKE_CLIENT_ID), "Session state can't be present");
    }

    @Test
    public void testSerializabilityOfPublishedMessage() {
        LOG.info("testSerializabilityOfPublishedMessage");
        MVStore mvStore = new MVStore.Builder()
            .fileName(BrokerConstants.DEFAULT_PERSISTENT_PATH)
            .autoCommitDisabled()
            .open();
        final MVMap.Builder<String, SessionRegistry.PublishedMessage> builder =
            new MVMap.Builder<String, SessionRegistry.PublishedMessage>()
                .valueType(new EnqueuedMessageValueType());

        final ByteBuf payload = Unpooled.wrappedBuffer("Hello World!".getBytes(StandardCharsets.UTF_8));
        SessionRegistry.PublishedMessage msg = new SessionRegistry.PublishedMessage(Topic.asTopic("/say"),
            MqttQoS.AT_LEAST_ONCE, payload, false, Instant.MAX);
        try {
            // store a message in the MVStore
            final String mapName = "test_map";
            MVMap<String, SessionRegistry.PublishedMessage> persistentMap = mvStore.openMap(mapName, builder);
            String key = "message";
            persistentMap.put(key, msg);
            mvStore.close();

            // reopen the MVStore and read it
            mvStore = new MVStore.Builder()
                .fileName(BrokerConstants.DEFAULT_PERSISTENT_PATH)
                .autoCommitDisabled()
                .open();
            final SessionRegistry.PublishedMessage reloadedMsg = mvStore.openMap(mapName, builder).get(key);

            // Verify
            assertEquals("/say", reloadedMsg.topic.toString());
        } finally {
            mvStore.close();
            File dbFile = new File(BrokerConstants.DEFAULT_PERSISTENT_PATH);
            if (dbFile.exists()) {
                dbFile.delete();
            }
            assertFalse(dbFile.exists());
        }
    }

    @Test
    public void givenSessionWithExpireTimeWhenAfterExpirationIsPassedThenSessionIsRemoved() {
        LOG.info("givenSessionWithExpireTimeWhenAfterExpirationIsPassedThenSessionIsRemoved");

        // insert a not clean session that should expire in GLOBAL_SESSION_EXPIRY_SECONDS (100 days)
        final String clientId = "client_to_be_removed";
        final SessionRegistry.SessionCreationResult res = sut.createOrReopenSession(connMsg.cleanSession(false).build(), clientId, "User");
        assertEquals(SessionRegistry.CreationModeEnum.CREATED_CLEAN_NEW, res.mode, "Not clean session must be created");

        // remove it, so that it's tracked in the inner delay queue
        sut.connectionClosed(res.session);
        assertEquals(1, sessionRepository.list().size(), "Not clean session must be persisted");

        // move time forward
        Duration moreThenSessionExpiration = Duration.ofSeconds(GLOBAL_SESSION_EXPIRY_SECONDS).plusSeconds(10);
        slidingClock.forward(moreThenSessionExpiration);

        // check the session has been removed
        Awaitility
            .await()
            .atMost(3 * SessionRegistry.EXPIRED_SESSION_CLEANER_TASK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS)
            .until(sessionsList(), Matchers.empty());
    }

    @Test
    public void givenSessionWithSubscriptionWhenSessionExpiresThenSubscriptionIsRemovedFromDirectory() {
        LOG.info("givenSessionWithSubscriptionWhenSessionExpiresThenSubscriptionIsRemovedFromDirectory");
        final String clientId = "client_to_be_removed";
        final SessionRegistry.SessionCreationResult res = sut.createOrReopenSession(connMsg.cleanSession(false).build(), clientId, "User");
        assertEquals(SessionRegistry.CreationModeEnum.CREATED_CLEAN_NEW, res.mode, "Not clean session must be created");
        res.session.completeConnection();

        // subscribe the session to a topic
        final Topic topic = new Topic("a/secret");
        final Subscription subscription = new Subscription(clientId, topic, MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        subscriptions.add(subscription);
        res.session.addSubscription(subscription);
        assertEquals(1, subscriptions.matchWithoutQosSharpening(topic).size(), "Subscription must be present in directory");

        // disconnect, so that it's tracked for expiration
        sut.connectionClosed(res.session);

        // move time forward over the expiration
        slidingClock.forward(Duration.ofSeconds(GLOBAL_SESSION_EXPIRY_SECONDS).plusSeconds(10));

        Awaitility
            .await()
            .atMost(3 * SessionRegistry.EXPIRED_SESSION_CLEANER_TASK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS)
            .until(sessionsList(), Matchers.empty());
        assertNull(sut.retrieve(clientId), "Expired session must be removed from the pool");

        // Verify the subscription of the expired session is not anymore in the directory
        assertTrue(subscriptions.matchWithoutQosSharpening(topic).isEmpty(),
            "Subscriptions of an expired session must be removed from the subscriptions directory");
        assertTrue(subscriptions.clientSubscriptions(clientId).isEmpty(),
            "No subscriptions must be left for the expired session's client id");
    }

    @Test
    public void givenCleanSessionWithSubscriptionWhenBrokerCrashesAndRestartsThenSubscriptionDoesNotOutliveTheSession() {
        LOG.info("givenCleanSessionWithSubscriptionWhenBrokerCrashesAndRestartsThenSubscriptionDoesNotOutliveTheSession");
        final String clientId = "client_X";
        final Topic topic = new Topic("a/secret");

        // storages that survive the crash, queues of clean sessions are in memory so they are lost
        final ISubscriptionsRepository subscriptionsRepository = new MemorySubscriptionsRepository();
        final ISessionsRepository persistedSessions = memorySessionsRepository();
        final MetricsProvider mp = new MetricsProviderNull();
        final MetricsProvider mpAfterRestart = new MetricsProviderNull();
        final Authorizator permitAll = new Authorizator(new PermitAllAuthorizatorPolicy());

        // user A connects with clean session (expiry 0), subscribes and the broker is killed while A is connected
        final ISubscriptionsDirectory directoryBeforeCrash = new CTrieSubscriptionDirectory();
        directoryBeforeCrash.init(subscriptionsRepository);
        final SessionEventLoopGroup loopsBeforeCrash = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        final SessionRegistry beforeCrash = new SessionRegistry(directoryBeforeCrash, persistedSessions, new MemoryQueueRepository(),
            permitAll, scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loopsBeforeCrash, mp);
        final SessionRegistry.SessionCreationResult resA = beforeCrash.createOrReopenSession(connMsg.cleanSession(true).build(), clientId, "A");
        resA.session.completeConnection();
        final Subscription subscription = new Subscription(clientId, topic, MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        directoryBeforeCrash.add(subscription, false);
        resA.session.addSubscription(subscription);
        loopsBeforeCrash.terminate();
        assertThat(subscriptionsRepository.listSubscriptionsForClient(clientId))
            .overridingErrorMessage("Subscription is not persisted because session is clean")
            .isEmpty();
        // no connectionClosed(), no close(): simulate process killed

        // restart on the same storages
        final ISubscriptionsDirectory directoryAfterRestart = new CTrieSubscriptionDirectory();
        directoryAfterRestart.init(subscriptionsRepository);
        final SessionEventLoopGroup loopsAfterRestart = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mpAfterRestart);
        final SessionRegistry afterRestart = new SessionRegistry(directoryAfterRestart, persistedSessions, new MemoryQueueRepository(),
            permitAll, scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loopsAfterRestart, mpAfterRestart);
        assertNull(afterRestart.retrieve(clientId), "Clean session must not be recreated, its queue was in memory");

        // user B connects with the same client id and subscribes to nothing
        afterRestart.createOrReopenSession(connMsg.cleanSession(true).build(), clientId, "B");

        assertThat(directoryAfterRestart.matchWithoutQosSharpening(topic))
            .overridingErrorMessage("Subscription of the lost clean session must not be served to the new session with the same client id")
            .isEmpty();
        assertThat(subscriptionsRepository.listSubscriptionsForClient(clientId))
            .overridingErrorMessage("Subscription of the lost clean session must never be saved")
            .isEmpty();
        loopsAfterRestart.terminate();
    }

    //1. User A connects with MQTT 5, Clean Start 1 and session expiry 600. A subscribes to a/secret, then disconnects, so the session is only tracked for expiry.
    //2. The test checks that nothing was written to the subscriptions repository.
    //3. It stops the broker gracefully with close(), restarts on the same storage, and checks that the session is not recreated. 
    //4. User B connects with the same client id. The test checks that nothing matches a/secret in the directory and that the repository still holds nothing.
    @Test
    public void givenMqtt5CleanStartSessionWithExpiryAndSubscriptionWhenBrokerStopsAndRestartsThenSubscriptionDoesNotOutliveTheSession() {
        LOG.info("givenMqtt5CleanStartSessionWithExpiryAndSubscriptionWhenBrokerStopsAndRestartsThenSubscriptionDoesNotOutliveTheSession");
        final String clientId = "client_X";
        final Topic topic = new Topic("a/secret");

        // storages that survive the restart, the queue of a Clean Start 1 session is in memory so it's lost
        final ISubscriptionsRepository subscriptionsRepository = new MemorySubscriptionsRepository();
        final ISessionsRepository persistedSessions = memorySessionsRepository();
        final MetricsProvider mpBeforeStop = new MetricsProviderNull();
        final MetricsProvider mpAfterRestart = new MetricsProviderNull();
        final Authorizator permitAll = new Authorizator(new PermitAllAuthorizatorPolicy());

        // MQTT5 Clean Start 1 with a session expiry above 0
        final MqttProperties sessionExpiry = new MqttProperties();
        sessionExpiry.add(new MqttProperties.IntegerProperty(MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), 600));
        final MqttConnectMessage mqtt5CleanStartWithExpiry = MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(clientId)
            .cleanSession(true)
            .properties(sessionExpiry)
            .build();

        // user A connects, subscribes and disconnects, the session is only tracked for expiration
        final ISubscriptionsDirectory directoryBeforeStop = new CTrieSubscriptionDirectory();
        directoryBeforeStop.init(subscriptionsRepository);
        final SessionEventLoopGroup loopsBeforeStop = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mpBeforeStop);
        final SessionRegistry beforeStop = new SessionRegistry(directoryBeforeStop, persistedSessions, new MemoryQueueRepository(),
            permitAll, scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loopsBeforeStop, mpBeforeStop);
        final SessionRegistry.SessionCreationResult resA = beforeStop.createOrReopenSession(mqtt5CleanStartWithExpiry, clientId, "A");
        resA.session.completeConnection();
        final Subscription subscription = new Subscription(clientId, topic, MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        // same decision taken by PostOffice: persist only subscriptions of not clean sessions
        directoryBeforeStop.add(subscription, !resA.session.isClean());
        resA.session.addSubscription(subscription);
        beforeStop.connectionClosed(resA.session);
        loopsBeforeStop.terminate();
        assertThat(subscriptionsRepository.listSubscriptionsForClient(clientId))
            .overridingErrorMessage("Subscription is not persisted because session is clean")
            .isEmpty();

        // graceful stop of the broker, the in-memory expiration tracking is lost
        beforeStop.close();

        // restart on the same storages
        final ISubscriptionsDirectory directoryAfterRestart = new CTrieSubscriptionDirectory();
        directoryAfterRestart.init(subscriptionsRepository);
        final SessionEventLoopGroup loopsAfterRestart = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mpAfterRestart);
        final SessionRegistry afterRestart = new SessionRegistry(directoryAfterRestart, persistedSessions, new MemoryQueueRepository(),
            permitAll, scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loopsAfterRestart, mpAfterRestart);
        assertNull(afterRestart.retrieve(clientId), "Clean Start 1 session must not be recreated, its queue was in memory");

        // user B connects with the same client id and subscribes to nothing
        afterRestart.createOrReopenSession(mqtt5CleanStartWithExpiry, clientId, "B");

        assertThat(directoryAfterRestart.matchWithoutQosSharpening(topic))
            .overridingErrorMessage("Subscription of the lost Clean Start 1 session must not be served to the new session with the same client id")
            .isEmpty();
        assertThat(subscriptionsRepository.listSubscriptionsForClient(clientId))
            .overridingErrorMessage("Subscription of the lost Clean Start 1 session must never be saved")
            .isEmpty();
        loopsAfterRestart.terminate();
    }

    @Test
    public void givenOrphanedSubscriptionsStoredBeforeTheFixWhenBrokerStartsThenTheyAreRemoved() {
        LOG.info("givenOrphanedSubscriptionsStoredBeforeTheFixWhenBrokerStartsThenTheyAreRemoved");
        final String orphanClientId = "orphan_client";
        final String recreatedClientId = "recreated_client";
        final Topic topic = new Topic("a/secret");
        final MqttSubscriptionOption option = MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE);

        // storages as left by a previous version of the broker
        final ISubscriptionsRepository subscriptionsRepository = new MemorySubscriptionsRepository();
        // subscriptions (normal and shared) of a client with no session to recreate, because its queue was in memory
        subscriptionsRepository.addNewSubscription(new Subscription(orphanClientId, topic, option));
        subscriptionsRepository.addNewSharedSubscription(new Subscription(orphanClientId, new Topic("a/shared"), option, new ShareName("group")));
        // subscription of a persistent client whose session is recreated at startup
        subscriptionsRepository.addNewSubscription(new Subscription(recreatedClientId, topic, option));

        final ISessionsRepository persistedSessions = memorySessionsRepository();
        persistedSessions.saveSession(new ISessionsRepository.SessionData(orphanClientId, MqttVersion.MQTT_5, 600, slidingClock).withExpirationComputed());
        persistedSessions.saveSession(new ISessionsRepository.SessionData(recreatedClientId, MqttVersion.MQTT_3_1_1, GLOBAL_SESSION_EXPIRY_SECONDS, slidingClock).withExpirationComputed());
        final IQueueRepository queues = new MemoryQueueRepository();
        queues.getOrCreateQueue(recreatedClientId);

        // broker startup, in the same order of Server
        final ISubscriptionsDirectory directory = new CTrieSubscriptionDirectory();
        directory.init(subscriptionsRepository);
        final MetricsProvider mp = new MetricsProviderNull();
        final SessionEventLoopGroup loops = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        final SessionRegistry registry = new SessionRegistry(directory, persistedSessions, queues,
            new Authorizator(new PermitAllAuthorizatorPolicy()), scheduler, slidingClock, GLOBAL_SESSION_EXPIRY_SECONDS, loops, mp);

        assertNull(registry.retrieve(orphanClientId), "Session without queue is not recreated");
        assertNotNull(registry.retrieve(recreatedClientId), "Session with queue is recreated");

        assertThat(subscriptionsRepository.listSubscriptionsForClient(orphanClientId))
            .overridingErrorMessage("Orphaned subscriptions must be removed from the storage at startup")
            .isEmpty();
        assertThat(directory.clientSubscriptions(orphanClientId)).isEmpty();
        assertThat(directory.matchWithoutQosSharpening(topic))
            .overridingErrorMessage("Only the subscription of the recreated session must be left in the directory")
            .extracting(Subscription::getClientId)
            .containsExactly(recreatedClientId);
        assertThat(subscriptionsRepository.listSubscriptionsForClient(recreatedClientId))
            .overridingErrorMessage("Subscriptions of a recreated session must be kept")
            .hasSize(1);

        loops.terminate();
    }

    @Test
    public void givenSessionThatExpiresWhenReopenIsNotAnymoreTrackedForExpiration() throws InterruptedException {
        LOG.info("givenSessionThatExpiresWhenReopenIsNotAnymoreTrackedForExpiration");
        final String clientId = "client_to_be_removed";
        SessionRegistry.SessionCreationResult res = sut.createOrReopenSession(connMsg.cleanSession(false).build(), clientId, "User");
        assertEquals(SessionRegistry.CreationModeEnum.CREATED_CLEAN_NEW, res.mode, "Non clean session must be created");
        res.session.completeConnection();

        // remove it, so that it's tracked in the inner delay queue
        sut.connectionClosed(res.session);
        assertEquals(1, sessionRepository.list().size(), "Non clean session must be persisted");

        // Exercise
        // reopen the session
        res = sut.createOrReopenSession(connMsg.cleanSession(false).build(), clientId, "User");
        assertEquals(SessionRegistry.CreationModeEnum.REOPEN_EXISTING, res.mode, "Non clean session must be re-opened");

        // move time forward
        Duration moreThenSessionExpiration = Duration.ofSeconds(GLOBAL_SESSION_EXPIRY_SECONDS).plusSeconds(10);
        slidingClock.forward(moreThenSessionExpiration);

        // Verify that the session reopened is still listed
        final Collection<ISessionsRepository.SessionData> activeSessions = sessionRepository.list();
        assertEquals(1, activeSessions.size(), "There must be active one session");
        final ISessionsRepository.SessionData element = activeSessions.iterator().next();
        assertFalse(element.expireAt().isPresent(), "Shouldn't have an expiration configured");

        // wait the session expiry thread kicks in for at least one execution
        Thread.sleep(3 * SessionRegistry.EXPIRED_SESSION_CLEANER_TASK_INTERVAL.toMillis());
        Awaitility
            .await()
            .atMost(2 * SessionRegistry.EXPIRED_SESSION_CLEANER_TASK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS)
            .until(sessionsList(), Matchers.not(Matchers.empty()));
    }

    protected Callable<Collection<ISessionsRepository.SessionData>> sessionsList() {
        return () -> sessionRepository.list();
    }
}

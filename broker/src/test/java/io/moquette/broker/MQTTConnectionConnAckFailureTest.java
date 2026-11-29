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

import io.moquette.broker.security.IAuthenticator;
import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.CTrieSubscriptionDirectory;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.metrics.MetricsProvider;
import io.moquette.metrics.MetricsProviderNull;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.broker.NettyChannelAssertions.assertEqualsConnAck;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_ACCEPTED;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When the CONNACK can't be written the connection is lost before it was established: the session is closed
 * as for any lost connection, its will published once (issue #821).
 */
public class MQTTConnectionConnAckFailureTest {

    private static final String CLIENT_ID = "connack_failure_client";
    private static final BrokerConfiguration CONFIG = new BrokerConfiguration(true, true, false, NO_BUFFER_FLUSH);

    private SessionRegistry sessionRegistry;
    private PostOffice postOffice;
    private IAuthenticator authenticator;
    private ScheduledExecutorService scheduler;
    private final AtomicInteger firedWills = new AtomicInteger();
    private final AtomicInteger lostConnections = new AtomicInteger();

    @BeforeEach
    public void setUp() {
        scheduler = Executors.newScheduledThreadPool(1);
        authenticator = new MockAuthenticator(singleton(CLIENT_ID), singletonMap("user", "pwd"));
        ISubscriptionsDirectory subscriptions = new CTrieSubscriptionDirectory();
        subscriptions.init(new MemorySubscriptionsRepository());
        final MetricsProvider mp = new MetricsProviderNull();
        final Authorizator permitAll = new Authorizator(new PermitAllAuthorizatorPolicy());
        final SessionEventLoopGroup loopsGroup = new SessionEventLoopGroup(
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        ISessionsRepository sessionsRepository = memorySessionsRepository();
        sessionRegistry = new SessionRegistry(subscriptions, sessionsRepository, new MemoryQueueRepository(), permitAll,
            scheduler, loopsGroup, mp);
        postOffice = new PostOffice(subscriptions, new MemoryRetainedRepository(), sessionRegistry, sessionsRepository,
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp) {
            @Override
            public void fireWill(Session bindedSession) {
                firedWills.incrementAndGet();
                super.fireWill(bindedSession);
            }

            @Override
            void dispatchConnectionLost(String clientId, String userName) {
                lostConnections.incrementAndGet();
                super.dispatchConnectionLost(clientId, userName);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    @Test
    public void givenCleanSessionWhenTheConnAckCantBeWrittenThenTheSessionIsRemovedAndTheWillPublishedOnce()
        throws Exception {
        final MQTTConnection connection = connectionFailingConnAck();

        connection.processConnect(connectWithWill(true)).completableFuture().get(5, TimeUnit.SECONDS);
        // the CONNACK write failed and the connection was closed: Netty notifies the connection lost
        assertFalse(connection.channel.isOpen(), "The connection must be closed");
        connection.handleConnectionLost();

        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> sessionRegistry.retrieve(CLIENT_ID) == null);
        assertEquals(1, firedWills.get(), "The will must be published once");
    }

    @Test
    public void givenPersistentSessionWhenTheConnAckCantBeWrittenThenTheSessionIsDisconnectedAndCanBeResumed()
        throws Exception {
        final MQTTConnection connection = connectionFailingConnAck();

        connection.processConnect(connectWithWill(false)).completableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(connection.channel.isOpen(), "The connection must be closed");
        connection.handleConnectionLost();

        Awaitility.await().atMost(Duration.ofSeconds(2))
            .until(() -> sessionRegistry.retrieve(CLIENT_ID).disconnected());
        assertFalse(sessionRegistry.retrieve(CLIENT_ID).hasWill(), "The will, published, must not stay on the session");
        assertEquals(1, firedWills.get(), "The will must be published once");

        // the client reconnects and resumes its session
        final EmbeddedChannel channel = new EmbeddedChannel();
        final MQTTConnection reconnection = new MQTTConnection(channel, CONFIG, authenticator, sessionRegistry,
            postOffice);
        reconnection.processConnect(connectWithWill(false)).completableFuture().get(5, TimeUnit.SECONDS);
        final MqttConnAckMessage connAck = channel.readOutbound();
        assertEqualsConnAck(CONNECTION_ACCEPTED, connAck);
        assertTrue(connAck.variableHeader().isSessionPresent(), "The session must be resumed");
        assertTrue(sessionRegistry.retrieve(CLIENT_ID).connected());
    }

    @Test
    public void givenConnectionLostBeforeTheClientIdIsSetThenTheSessionIsClosedAndTheWillPublishedOnce()
        throws Exception {
        final EmbeddedChannel channel = new EmbeddedChannel();
        final MQTTConnection connection = new MQTTConnection(channel, CONFIG, authenticator, sessionRegistry,
            postOffice);
        // the connection drops while its CONNECT waits on the session loop: Netty notifies the connection lost
        // when the channel doesn't carry the client ID yet, so it's not routed to the session
        channel.close();
        connection.handleConnectionLost();

        connection.processConnect(connectWithWill(true)).completableFuture().get(5, TimeUnit.SECONDS);

        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> sessionRegistry.retrieve(CLIENT_ID) == null);
        assertEquals(1, firedWills.get(), "The will must be published once");
    }

    @Test
    public void givenConnectionLostWhileConnectingWhenNettyNotifiesItAfterTheClientIdIsSetThenItIsProcessedOnce()
        throws Exception {
        final EmbeddedChannel channel = new EmbeddedChannel();
        final MQTTConnection connection = new MQTTConnection(channel, CONFIG, authenticator, sessionRegistry,
            postOffice);
        channel.close();

        connection.processConnect(connectWithWill(false)).completableFuture().get(5, TimeUnit.SECONDS);
        // the notification of the connection lost comes after the client ID was set on the channel
        connection.handleConnectionLost();

        Awaitility.await().atMost(Duration.ofSeconds(2))
            .until(() -> sessionRegistry.retrieve(CLIENT_ID).disconnected());
        // the second processing would run on the session loop after the command routed above
        postOffice.routeCommand(CLIENT_ID, "test barrier", () -> null).completableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(1, firedWills.get(), "The will must be published once");
        assertEquals(1, lostConnections.get(), "The connection lost must be notified once");
    }

    private MQTTConnection connectionFailingConnAck() {
        final EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (msg instanceof MqttConnAckMessage) {
                    ReferenceCountUtil.release(msg);
                    promise.setFailure(new IOException("simulated write failure of the CONNACK"));
                    return;
                }
                ctx.write(msg, promise);
            }
        });
        return new MQTTConnection(channel, CONFIG, authenticator, sessionRegistry, postOffice);
    }

    private static MqttConnectMessage connectWithWill(boolean cleanSession) {
        return MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId(CLIENT_ID)
            .cleanSession(cleanSession)
            .willFlag(true)
            .willTopic("status/" + CLIENT_ID)
            .willQoS(MqttQoS.AT_MOST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8))
            .build();
    }
}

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
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.broker.NettyChannelAssertions.assertEqualsConnAck;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_ACCEPTED;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When the will of a taken over session can't be published, the new CONNECT is refused as for a session that
 * can't be created and the taken over connection is dropped: the session is closed as for any lost connection,
 * without its will, and the client can connect again.
 */
public class MQTTConnectionTakeoverWillFailureTest {

    private static final String CLIENT_ID = "taken_over_client";
    private static final BrokerConfiguration CONFIG = new BrokerConfiguration(true, true, false, NO_BUFFER_FLUSH);

    private SessionRegistry sessionRegistry;
    private PostOffice postOffice;
    private IAuthenticator authenticator;
    private ScheduledExecutorService scheduler;
    private final AtomicBoolean willPublishFails = new AtomicBoolean(true);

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
        sessionRegistry = new SessionRegistry(subscriptions, sessionsRepository, new MemoryQueueRepository(),
            permitAll, scheduler, loopsGroup, mp);
        postOffice = new PostOffice(subscriptions, new MemoryRetainedRepository(), sessionRegistry,
            sessionsRepository, ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp) {
            @Override
            public void fireWill(Session bindedSession) {
                if (willPublishFails.get()) {
                    throw new IllegalStateException("simulated failure publishing the will");
                }
                super.fireWill(bindedSession);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    @Test
    public void givenTakeoverWhenTheWillCantBePublishedThenTheConnectIsRefusedAndTheTakenOverConnectionDropped()
        throws Exception {
        final EmbeddedChannel takenOverChannel = new EmbeddedChannel();
        final MQTTConnection takenOver = new MQTTConnection(takenOverChannel, CONFIG, authenticator,
            sessionRegistry, postOffice);
        takenOver.processConnect(connectWithWill()).completableFuture().get(5, TimeUnit.SECONDS);
        assertEqualsConnAck(CONNECTION_ACCEPTED, takenOverChannel.readOutbound());

        final EmbeddedChannel newChannel = new EmbeddedChannel();
        final MQTTConnection newConnection = new MQTTConnection(newChannel, CONFIG, authenticator, sessionRegistry,
            postOffice);
        newConnection.processConnect(connectWithWill()).completableFuture().get(5, TimeUnit.SECONDS);

        assertEqualsConnAck(CONNECTION_REFUSED_SERVER_UNAVAILABLE, newChannel.readOutbound());
        assertFalse(takenOverChannel.isOpen(), "The taken over connection must be dropped");
        assertFalse(sessionRegistry.retrieve(CLIENT_ID).hasWill(),
            "The will must not stay on the session, to be published by the close of the connection");

        // Netty notifies the close of the dropped connection: the session ends as for any lost connection
        takenOver.handleConnectionLost();
        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> sessionRegistry.retrieve(CLIENT_ID) == null);

        // the client connects again
        willPublishFails.set(false);
        final EmbeddedChannel retryChannel = new EmbeddedChannel();
        final MQTTConnection retry = new MQTTConnection(retryChannel, CONFIG, authenticator, sessionRegistry,
            postOffice);
        retry.processConnect(connectWithWill()).completableFuture().get(5, TimeUnit.SECONDS);
        assertEqualsConnAck(CONNECTION_ACCEPTED, retryChannel.readOutbound());
        assertTrue(sessionRegistry.retrieve(CLIENT_ID).connected());
    }

    private static MqttConnectMessage connectWithWill() {
        return MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId(CLIENT_ID)
            .cleanSession(true)
            .willFlag(true)
            .willTopic("status/" + CLIENT_ID)
            .willQoS(MqttQoS.AT_MOST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8))
            .build();
    }
}

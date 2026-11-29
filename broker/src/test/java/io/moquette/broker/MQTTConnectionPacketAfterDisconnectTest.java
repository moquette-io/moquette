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

import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.CTrieSubscriptionDirectory;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.metrics.MetricsProvider;
import io.moquette.metrics.MetricsProviderNull;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A client sends nothing after its DISCONNECT [MQTT-3.14.4-1]; if it does, that packet must not make the broker
 * close the connection as for a protocol error, which would publish the will that the DISCONNECT discarded.
 */
public class MQTTConnectionPacketAfterDisconnectTest {

    private static final String CLIENT_ID = "disconnecting_client";
    // Topic Alias not enabled: a PUBLISH using one is a protocol error found on the Netty thread
    private static final BrokerConfiguration CONFIG = new BrokerConfiguration(true, true, false, NO_BUFFER_FLUSH);

    private PostOffice postOffice;
    private MQTTConnection connection;
    private EmbeddedChannel channel;
    private ScheduledExecutorService scheduler;
    private final AtomicInteger firedWills = new AtomicInteger();

    @BeforeEach
    public void setUp() {
        scheduler = Executors.newScheduledThreadPool(1);
        ISubscriptionsDirectory subscriptions = new CTrieSubscriptionDirectory();
        subscriptions.init(new MemorySubscriptionsRepository());
        final MetricsProvider mp = new MetricsProviderNull();
        final Authorizator permitAll = new Authorizator(new PermitAllAuthorizatorPolicy());
        final SessionEventLoopGroup loopsGroup = new SessionEventLoopGroup(
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        ISessionsRepository sessionsRepository = memorySessionsRepository();
        final SessionRegistry sessionRegistry = new SessionRegistry(subscriptions, sessionsRepository,
            new MemoryQueueRepository(), permitAll, scheduler, loopsGroup, mp);
        postOffice = new PostOffice(subscriptions, new MemoryRetainedRepository(), sessionRegistry, sessionsRepository,
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp) {
            @Override
            public void fireWill(Session bindedSession) {
                firedWills.incrementAndGet();
                super.fireWill(bindedSession);
            }
        };
        channel = new EmbeddedChannel();
        connection = new MQTTConnection(channel, CONFIG,
            new MockAuthenticator(singleton(CLIENT_ID), singletonMap("user", "pwd")), sessionRegistry, postOffice);
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    @Test
    public void givenAFaultyPublishAfterANormalDisconnectThenTheWillIsNotPublished() throws Exception {
        connection.processConnect(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(CLIENT_ID)
            .willFlag(true)
            .willTopic("status/" + CLIENT_ID)
            .willQoS(MqttQoS.AT_MOST_ONCE)
            .willMessage("Goodbye".getBytes(StandardCharsets.UTF_8))
            .build()).completableFuture().get(5, TimeUnit.SECONDS);

        // the session loop is still busy when the Netty thread reads the PUBLISH behind the DISCONNECT
        final CountDownLatch nettyThreadDone = new CountDownLatch(1);
        postOffice.routeCommand(CLIENT_ID, "busy session loop", () -> {
            nettyThreadDone.await(5, TimeUnit.SECONDS);
            return null;
        });
        connection.handleMessage(MqttMessageBuilders.disconnect()
            .reasonCode(MqttReasonCodes.Disconnect.NORMAL_DISCONNECT.byteValue())
            .build());
        final MqttPublishMessage publishWithTopicAlias = publishWithTopicAlias();
        connection.handleMessage(publishWithTopicAlias);
        // released by the Netty handler after handleMessage
        ReferenceCountUtil.release(publishWithTopicAlias);
        nettyThreadDone.countDown();
        // what Netty notifies once the channel is closed, after the DISCONNECT or the protocol error
        connection.handleConnectionLost();
        postOffice.routeCommand(CLIENT_ID, "after the connection lost", () -> null)
            .completableFuture().get(5, TimeUnit.SECONDS);

        assertEquals(0, firedWills.get(), "The will must be discarded on a DISCONNECT with reason code 0x00");
    }

    private static MqttPublishMessage publishWithTopicAlias() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value(), 1));
        return new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
            new MqttPublishVariableHeader("some/topic", 0, properties),
            Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8));
    }
}

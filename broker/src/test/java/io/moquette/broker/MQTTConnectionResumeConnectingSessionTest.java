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
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.broker.NettyChannelAssertions.assertEqualsConnAck;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.CONNECTION_ACCEPTED;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A CONNECT that resumes a session whose own CONNACK is still being written takes the session over: when the
 * old CONNACK is then written, the session stays with the new connection.
 */
public class MQTTConnectionResumeConnectingSessionTest {

    private static final String CLIENT_ID = "resumed_while_connecting";
    private static final String TOPIC = "resumed/topic";
    private static final BrokerConfiguration CONFIG = new BrokerConfiguration(true, true, false, NO_BUFFER_FLUSH);

    private SessionRegistry sessionRegistry;
    private PostOffice postOffice;
    private IAuthenticator authenticator;
    private ScheduledExecutorService scheduler;

    /** Holds the CONNACK write, to complete it when the test decides. */
    private static final class HeldConnAck extends ChannelOutboundHandlerAdapter {
        private ChannelHandlerContext ctx;
        private MqttConnAckMessage connAck;
        private ChannelPromise promise;

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
            if (msg instanceof MqttConnAckMessage && connAck == null) {
                this.ctx = ctx;
                this.connAck = (MqttConnAckMessage) msg;
                this.promise = promise;
                return;
            }
            ctx.write(msg, promise);
        }

        void completeWrite() {
            ctx.writeAndFlush(connAck, promise);
        }

        /** The CONNACK was on the wire before its connection was closed by the takeover. */
        void reportWritten() {
            ReferenceCountUtil.release(connAck);
            promise.setSuccess();
        }
    }

    @BeforeEach
    public void setUp() {
        scheduler = Executors.newScheduledThreadPool(1);
        authenticator = new MockAuthenticator(singleton(CLIENT_ID), singletonMap("user", "pwd"));
        ISubscriptionsDirectory subscriptions = new CTrieSubscriptionDirectory();
        subscriptions.init(new MemorySubscriptionsRepository());
        final MetricsProvider mp = new MetricsProviderNull();
        final Authorizator permitAll = new Authorizator(new PermitAllAuthorizatorPolicy());
        final SessionEventLoopGroup loopsGroup =
            new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        ISessionsRepository sessionsRepository = memorySessionsRepository();
        sessionRegistry = new SessionRegistry(subscriptions, sessionsRepository, new MemoryQueueRepository(), permitAll,
            scheduler, loopsGroup, mp);
        postOffice = new PostOffice(subscriptions, new MemoryRetainedRepository(), sessionRegistry, sessionsRepository,
            ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp);
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    @Test
    public void givenSessionResumedWhileConnectingWhenTheOldConnAckIsSentThenTheNewConnectionKeepsTheSession()
        throws Exception {
        final HeldConnAck oldConnAck = new HeldConnAck();
        final HeldConnAck newConnAck = new HeldConnAck();
        final MQTTConnection oldConnection = connection(oldConnAck);
        final MQTTConnection newConnection = connection(newConnAck);
        oldConnection.processConnect(resumingConnect()).completableFuture().get(5, TimeUnit.SECONDS);
        newConnection.processConnect(resumingConnect()).completableFuture().get(5, TimeUnit.SECONDS);

        // the old CONNACK completes first, then the new one
        oldConnAck.reportWritten();
        newConnAck.completeWrite();

        assertFalse(oldConnection.isConnected(), "The taken over connection must not be established by its CONNACK");
        final EmbeddedChannel channel = (EmbeddedChannel) newConnection.channel;
        final MqttConnAckMessage connAck = channel.readOutbound();
        assertEqualsConnAck(CONNECTION_ACCEPTED, connAck);
        assertTrue(channel.isOpen(), "The new connection must stay open");
        final Session session = sessionRegistry.retrieve(CLIENT_ID);
        assertNotNull(session, "The session must still exist");
        assertTrue(session.connected(), "The session must be connected");
        assertTrue(session.isBoundTo(newConnection), "The session must be bound to the new connection");

        newConnection.processSubscribe(MqttMessageBuilders.subscribe()
            .messageId(1)
            .addSubscription(MqttQoS.AT_MOST_ONCE, TOPIC)
            .build()).completableFuture().get(5, TimeUnit.SECONDS);
        // the SUBACK is written by the subscribe command, completed by now
        final Object subAck = channel.readOutbound();
        assertTrue(subAck instanceof MqttSubAckMessage, "The subscription must be acknowledged, got " + subAck);

        final MqttPublishMessage message = MqttMessageBuilders.publish()
            .topicName(TOPIC)
            .qos(MqttQoS.AT_MOST_ONCE)
            .payload(Unpooled.copiedBuffer("Hello", StandardCharsets.UTF_8))
            .build();
        postOffice.internalPublish(message).completableFuture().get(5, TimeUnit.SECONDS);
        // released by its caller, as Server.internalPublish does
        ReferenceCountUtil.release(message);
        final MqttMessage publish = channel.flushOutbound().readOutbound();
        assertNotNull(publish, "The new connection must receive the message");
        assertEquals(MqttMessageType.PUBLISH, publish.fixedHeader().messageType(), "The new connection must receive");
        ReferenceCountUtil.release(publish);
    }

    private MQTTConnection connection(HeldConnAck heldConnAck) {
        return new MQTTConnection(new EmbeddedChannel(heldConnAck), CONFIG, authenticator, sessionRegistry, postOffice);
    }

    private static MqttConnectMessage resumingConnect() {
        final MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(
            MqttProperties.MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), 60));
        return MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(CLIENT_ID)
            .cleanSession(false)
            .properties(properties)
            .build();
    }
}

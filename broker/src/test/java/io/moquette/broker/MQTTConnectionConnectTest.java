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

import io.moquette.broker.security.IAuthenticator;
import io.moquette.broker.security.PemUtils;
import io.moquette.broker.security.PermitAllAuthorizatorPolicy;
import io.moquette.broker.subscriptions.CTrieSubscriptionDirectory;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.ssl.SslHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.cert.Certificate;
import java.security.cert.CertificateEncodingException;
import java.util.HashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static io.moquette.broker.MQTTConnectionPublishTest.memorySessionsRepository;
import static io.moquette.broker.NettyChannelAssertions.assertEqualsConnAck;

import io.moquette.metrics.MetricsProvider;
import io.moquette.metrics.MetricsProviderNull;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.*;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MQTTConnectionConnectTest {

    private static final String FAKE_CLIENT_ID = "FAKE_123";
    private static final String TEST_USER = "fakeuser";
    private static final String TEST_PWD = "fakepwd";
    private static final String EVIL_TEST_USER = "eviluser";
    private static final String EVIL_TEST_PWD = "unsecret";

    private MQTTConnection sut;
    private EmbeddedChannel channel;
    private SessionRegistry sessionRegistry;
    private MqttMessageBuilders.ConnectBuilder connMsg;
    private static final BrokerConfiguration CONFIG = new BrokerConfiguration(true, true, NO_BUFFER_FLUSH);
    private IAuthenticator mockAuthenticator;
    private PostOffice postOffice;
    private MemoryQueueRepository queueRepository;
    private ScheduledExecutorService scheduler;

    @BeforeEach
    public void setUp() {
        scheduler = Executors.newScheduledThreadPool(1);
        connMsg = MqttMessageBuilders.connect().protocolVersion(MqttVersion.MQTT_3_1).cleanSession(true);

        mockAuthenticator = new MockAuthenticator(singleton(FAKE_CLIENT_ID), singletonMap(TEST_USER, TEST_PWD));

        ISubscriptionsDirectory subscriptions = new CTrieSubscriptionDirectory();
        ISubscriptionsRepository subscriptionsRepository = new MemorySubscriptionsRepository();
        subscriptions.init(subscriptionsRepository);
        queueRepository = new MemoryQueueRepository();

        final MetricsProvider mp = new MetricsProviderNull();
        final PermitAllAuthorizatorPolicy authorizatorPolicy = new PermitAllAuthorizatorPolicy();
        final Authorizator permitAll = new Authorizator(authorizatorPolicy);
        final SessionEventLoopGroup loopsGroup = new SessionEventLoopGroup(ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, 1024, mp);
        ISessionsRepository fakeSessionRepo = memorySessionsRepository();
        sessionRegistry = new SessionRegistry(subscriptions, fakeSessionRepo, queueRepository, permitAll, scheduler, loopsGroup, mp);
        postOffice = new PostOffice(subscriptions, new MemoryRetainedRepository(), sessionRegistry, fakeSessionRepo,
                                    ConnectionTestUtils.NO_OBSERVERS_INTERCEPTOR, permitAll, loopsGroup, mp);

        sut = createMQTTConnection(CONFIG);
        channel = (EmbeddedChannel) sut.channel;
    }

    @AfterEach
    public void tearDown() {
        scheduler.shutdown();
    }

    private MQTTConnection createMQTTConnection(BrokerConfiguration config) {
        EmbeddedChannel channel = new EmbeddedChannel();
        return createMQTTConnection(config, channel, postOffice);
    }

    private MQTTConnection createMQTTConnectionWithPostOffice(BrokerConfiguration config, PostOffice postOffice) {
        EmbeddedChannel channel = new EmbeddedChannel();
        return createMQTTConnection(config, channel, postOffice);
    }

    private MQTTConnection createMQTTConnection(BrokerConfiguration config, Channel channel, PostOffice postOffice) {
        return new MQTTConnection(channel, config, mockAuthenticator, sessionRegistry, postOffice);
    }

    @Test
    public void testZeroByteClientIdWithCleanSession() throws InterruptedException, ExecutionException {
        // Connect message with clean session set to true and client id is null.
        MqttConnectMessage msg = MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .clientId(null)
            .cleanSession(true)
            .build();

        sut.processConnect(msg).completableFuture().get();
        assertEqualsConnAck("Connection must be accepted", CONNECTION_ACCEPTED, channel.readOutbound());
        assertNotNull("unique clientid must be generated", sut.getClientId());
        assertTrue(sessionRegistry.retrieve(sut.getClientId()).isClean(), "clean session flag must be true");
        assertTrue(channel.isOpen(), "Connection must be open");
    }

    @Test
    public void invalidAuthentication() {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER + "_fake")
            .password(TEST_PWD)
            .build();

        // Exercise
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection should be closed by the broker.");
    }

    @Test
    public void rejectedConnectionIgnoresMessagesWhileConnAckWriteIsPending() {
        AtomicInteger connAckWrites = new AtomicInteger();
        AtomicReference<ChannelPromise> writePromise = new AtomicReference<>();
        channel.pipeline().addLast(
                new ChannelOutboundHandlerAdapter() {
                    @Override
                    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                        if (msg instanceof MqttConnAckMessage) {
                            connAckWrites.incrementAndGet();
                            writePromise.set(promise);
                        } else {
                            ctx.write(msg, promise);
                        }
                    }
                });

        MqttConnectMessage rejectedMsg =
                connMsg.clientId(FAKE_CLIENT_ID)
                        .username(TEST_USER + "_fake")
                        .password(TEST_PWD)
                        .build();
        sut.processConnect(rejectedMsg);

        assertNotNull(writePromise.get());
        assertFalse(writePromise.get().isDone(), "CONNACK write should still be pending");
        assertEquals(1, connAckWrites.get());

        MqttPublishMessage publish = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .messageId(1)
                .payload(Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8))
                .build();
        try {
            sut.handleMessage(publish);
        } finally {
            publish.release();
        }

        MqttConnectMessage secondConnect =
                connMsg.clientId(FAKE_CLIENT_ID)
                        .username(TEST_USER)
                        .password(TEST_PWD)
                        .build();
        sut.handleMessage(secondConnect);

        MqttMessage pingReq =
                new MqttMessage(
                        new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0));
        sut.handleMessage(pingReq);

        assertNull(
                channel.readOutbound(),
                "Messages received on a rejected connection must not produce responses");
        assertEquals(1, connAckWrites.get(), "A rejected connection must not send a second CONNACK");
        assertTrue(channel.isOpen(), "The guard must not close the channel before the CONNACK is written");
        assertFalse(sut.isConnected(), "A rejected connection must not become connected");

        writePromise.get().setSuccess();
        channel.runPendingTasks();

        assertFalse(channel.isOpen(), "Connection should close once the CONNACK write completes");
    }

    @Test
    public void invalidAuthenticationClosesConnectionWhenConnAckWriteFails() {
        AtomicReference<ChannelPromise> writePromise = new AtomicReference<>();
        channel.pipeline().addLast(
                new ChannelOutboundHandlerAdapter() {
                    @Override
                    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                        if (msg instanceof MqttConnAckMessage) {
                            writePromise.set(promise);
                        } else {
                            ctx.write(msg, promise);
                        }
                    }
                });

        MqttConnectMessage msg =
                connMsg.clientId(FAKE_CLIENT_ID)
                        .username(TEST_USER + "_fake")
                        .password(TEST_PWD)
                        .build();
        sut.processConnect(msg);

        assertNotNull(writePromise.get());
        assertTrue(channel.isOpen(), "Connection must remain open while CONNACK is pending");

        writePromise.get().setFailure(new IOException("simulated CONNACK write failure"));
        channel.runPendingTasks();

        assertFalse(channel.isOpen(), "Connection should close when CONNACK writing fails");
    }

    @Test
    public void givenMQTT5ConnectWithUnsupportedAuthenticationMethodThenReplyConnAckWithBadAuthenticationMethodReturnCode() {
        final MqttProperties connectProperties = new MqttProperties();
        connectProperties.add(new MqttProperties.StringProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), 
            "UNSUPPORTED_AUTH_METH"));

        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_5)
            .properties(connectProperties)
            .build();

        // Exercise|
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection should be closed by the broker.");
    }
    
    @Test
    public void givenMQTT5ConnectionWithJustAuthenticationDataWithoutAuthenticationMethodThenReplyConnAckWithProtocolError() {
        final MqttProperties connectProperties = new MqttProperties();
        connectProperties.add(new MqttProperties.BinaryProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
            new byte[]{0x0C, 0x0A, 0x0F, 0x0E, 0x0B, 0x0A, 0x0B, 0x0E}));

        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_5)
            .properties(connectProperties)
            .build();

        // Exercise|
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_PROTOCOL_ERROR, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection should be closed by the broker.");
    }

    @Test
    public void authenticatorReceivesClientRemoteAddress()
            throws InterruptedException, ExecutionException {
        InetSocketAddress remoteAddress = new InetSocketAddress("127.0.0.1", 1883);
        IAuthenticator addressAwareAuthenticator = mock(IAuthenticator.class);
        when(addressAwareAuthenticator.checkValid(
                eq(FAKE_CLIENT_ID), eq(TEST_USER), any(byte[].class), eq(remoteAddress)))
            .thenReturn(true);
        EmbeddedChannel addressAwareChannel = new EmbeddedChannel() {
            @Override
            public SocketAddress remoteAddress() {
                return remoteAddress;
            }
        };
        MQTTConnection connection =
            new MQTTConnection(
                addressAwareChannel, CONFIG, addressAwareAuthenticator, sessionRegistry, postOffice);
        MqttConnectMessage msg =
            connMsg.clientId(FAKE_CLIENT_ID).username(TEST_USER).password(TEST_PWD).build();

        connection.processConnect(msg).completableFuture().get();

        verify(addressAwareAuthenticator)
            .checkValid(
                eq(FAKE_CLIENT_ID),
                eq(TEST_USER),
                any(byte[].class),
                eq(remoteAddress));
        addressAwareChannel.finishAndReleaseAll();
    }

    @Test
    public void testConnect_badClientID() throws ExecutionException, InterruptedException {
        connMsg.clientId("extremely_long_clientID_greater_than_23").build();

        // Exercise
        sut.processConnect(connMsg.clientId("extremely_long_clientID_greater_than_23").build()).completableFuture().get();

        // Verify
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
    }

    @Test
    public void testWillIsAccepted() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).willFlag(true)
            .willTopic("topic").willMessage("Topic message").build();

        // Exercise
        sut.processConnect(msg).completableFuture().get();

        // Verify
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
        assertTrue(channel.isOpen(), "Connection is accepted and therefore should remain open");
    }

    @Test
    public void whenConnectWithWillAndPayloadFormatIndicator_withInvalidWillPayload_thenReturnANegativeConnAck() throws ExecutionException, InterruptedException {
        MqttProperties.MqttProperty<Integer> payloadFormatInvalid = new MqttProperties.IntegerProperty(MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1);

        MqttProperties willProperties = new MqttProperties();
        willProperties.add(payloadFormatInvalid);

        byte[] invalidUtf8Payload = new byte[]{(byte) 0xC0, (byte) 0xC1, (byte) 0xF5, (byte) 0xFF};

        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .protocolVersion(MqttVersion.MQTT_5)
            .willFlag(true)
            .willTopic("topic")
            .willMessage(invalidUtf8Payload)
            .willProperties(willProperties)
            .build();

        // Exercise
        sut.processConnect(msg).completableFuture().get();

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_PAYLOAD_FORMAT_INVALID, channel.readOutbound());
    }

//    @Disabled("already covered by testWillMessageIsFiredOnClientKeepAliveExpiry and testWillMessageIsPublishedOnClientBadDisconnection")
//    @Test
//    public void testWillIsFired() throws ExecutionException, InterruptedException {
//        final PostOffice postOfficeMock = mock(PostOffice.class);
//        sut = createMQTTConnectionWithPostOffice(CONFIG, postOfficeMock);
//        channel = (EmbeddedChannel) sut.channel;
//
//        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).willFlag(true)
//            .willTopic("topic").willMessage("Topic message").build();
//        sut.processConnect(msg).completableFuture().get();
//
//        // Exercise
//        sut.handleConnectionLost();
//
//        // Verify
//        verify(postOfficeMock).fireWill(any(Session.class));
//        assertFalse(sut.isConnected(), "Connection MUST be disconnected");
//    }

    @Test
    public void acceptAnonymousClient() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).build();

        // Exercise
        sut.processConnect(msg).completableFuture().get();

        // Verify
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
        assertTrue(channel.isOpen(), "Connection is accepted and therefore must remain open");
    }

    @Test
    public void validAuthentication() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER).password(TEST_PWD).build();

        // Exercise
        sut.processConnect(msg).completableFuture().get();

        // Verify
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
        assertTrue(channel.isOpen(), "Connection is accepted and therefore must remain open");
    }

    @Test
    public void noPasswdAuthentication() {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER)
            .build();

        // Exercise
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection must be closed by the broker");
    }

    @Test
    public void peerCertAsUsernameAuthentication() throws CertificateEncodingException, IOException, InterruptedException {
        final byte[] PEER_CERT_BYTES = "PEER_CERT".getBytes(StandardCharsets.UTF_8);
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).build();
        BrokerConfiguration config = new BrokerConfiguration(false, true, false, 0);
        Certificate peerCertificate = mock(Certificate.class);

        // Add SslHandler to channel
        sut = createMQTTConnection(config);
        channel = (EmbeddedChannel) sut.channel;
        channel.pipeline().addFirst("ssl", createFakeSslHandler(peerCertificate));

        when(peerCertificate.getEncoded()).thenReturn(PEER_CERT_BYTES);
        mockAuthenticator = new MockAuthenticator(singleton(FAKE_CLIENT_ID),
            singletonMap(PemUtils.certificatesToPem(peerCertificate), null));

        // Exercise
        final MQTTConnection sslConnection = createMQTTConnection(config, sut.channel, postOffice);
        sslConnection.processConnect(msg);

        // Verify
        Thread.sleep(100);
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());
        assertTrue(channel.isOpen(), "Connection is accepted and therefore must remain open");
    }

    @Test
    public void peerCertAsUsernameAuthentication_badCert() throws CertificateEncodingException, IOException, InterruptedException {
        final byte[] PEER_CERT_BYTES = "BAD_PEER_CERT".getBytes(StandardCharsets.UTF_8);
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).build();
        BrokerConfiguration config = new BrokerConfiguration(false, true, false, 0);
        Certificate peerCertificate = mock(Certificate.class);

        // Add SslHandler to channel
        sut = createMQTTConnection(config);
        channel = (EmbeddedChannel) sut.channel;
        channel.pipeline().addFirst("ssl", createFakeSslHandler(peerCertificate));

        when(peerCertificate.getEncoded()).thenReturn(PEER_CERT_BYTES);
        mockAuthenticator = new MockAuthenticator(singleton(FAKE_CLIENT_ID), new HashMap<>());

        // Exercise
        final MQTTConnection sslConnection = createMQTTConnection(config, sut.channel, postOffice);
        sslConnection.processConnect(msg);

        // Verify
        Thread.sleep(100);
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection must be closed by the broker");
    }


    @Test
    public void prohibitAnonymousClient() {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID).build();
        BrokerConfiguration config = new BrokerConfiguration(false, true, NO_BUFFER_FLUSH);

        sut = createMQTTConnection(config);
        channel = (EmbeddedChannel) sut.channel;

        // Exercise
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection must be closed by the broker");
    }

    @Test
    public void prohibitAnonymousClient_providingUsername() {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER + "_fake")
            .build();
        BrokerConfiguration config = new BrokerConfiguration(false, true, NO_BUFFER_FLUSH);

        createMQTTConnection(config);

        // Exercise
        sut.processConnect(msg);

        // Verify
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection should be closed by the broker.");
    }

    @Test
    public void testZeroByteClientIdNotAllowed() {
        BrokerConfiguration config = new BrokerConfiguration(false, false, NO_BUFFER_FLUSH);

        sut = createMQTTConnection(config);
        channel = (EmbeddedChannel) sut.channel;

        // Connect message with clean session set to true and client id is null.
        MqttConnectMessage msg = connMsg.clientId(null)
            .protocolVersion(MqttVersion.MQTT_3_1_1)
            .cleanSession(true)
            .build();

        sut.processConnect(msg);
        assertEqualsConnAck("Zero byte client identifiers are not allowed",
                            CONNECTION_REFUSED_IDENTIFIER_REJECTED, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection must closed");
    }

    @Test
    public void testZeroByteClientIdWithoutCleanSession() {
        // Allow zero byte client ids
        // Connect message without clean session set to true but client id is still null
        MqttConnectMessage msg = MqttMessageBuilders.connect().clientId(null).protocolVersion(MqttVersion.MQTT_3_1_1)
            .build();

        sut.processConnect(msg);
        assertEqualsConnAck("Identifier must be rejected due to having clean session set to false",
                            CONNECTION_REFUSED_IDENTIFIER_REJECTED, channel.readOutbound());
        assertFalse(channel.isOpen(), "Connection must be closed by the broker");
    }

    @Test
    public void testBindWithSameClientIDBadCredentialsDoesntDropExistingClient() throws ExecutionException, InterruptedException {
        // Connect a client1
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER)
            .password(TEST_PWD)
            .build();
        sut.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());

        // create another connect same clientID but with bad credentials
        MqttConnectMessage evilClientConnMsg = MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_3_1)
            .clientId(FAKE_CLIENT_ID)
            .username(EVIL_TEST_USER)
            .password(EVIL_TEST_PWD)
            .build();

        EmbeddedChannel evilChannel = new EmbeddedChannel();

        // Exercise
        BrokerConfiguration config = new BrokerConfiguration(true, true, NO_BUFFER_FLUSH);
        final MQTTConnection evilConnection = createMQTTConnection(config, evilChannel, postOffice);
        evilConnection.processConnect(evilClientConnMsg);

        // Verify
        // the evil client gets a not auth notification
        assertEqualsConnAck(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, evilChannel.readOutbound());
        // the good client remains connected
        assertTrue(channel.isOpen(), "Original connected client must remain connected");
        assertFalse(evilChannel.isOpen(), "Channel trying to connect with bad credentials must be closed");
    }

    @Test
    public void testForceClientDisconnection_issue116() throws ExecutionException, InterruptedException {
        MqttConnectMessage msg = connMsg.clientId(FAKE_CLIENT_ID)
            .username(TEST_USER)
            .password(TEST_PWD)
            .build();
        sut.processConnect(msg).completableFuture().get();
        assertEqualsConnAck(CONNECTION_ACCEPTED, channel.readOutbound());

        // now create another connection and check the new one closes the older
        MQTTConnection anotherConnection = createMQTTConnection(CONFIG);
        anotherConnection.processConnect(msg).completableFuture().get();
        EmbeddedChannel anotherChannel = (EmbeddedChannel) anotherConnection.channel;
        assertEqualsConnAck(CONNECTION_ACCEPTED, anotherChannel.readOutbound());

        // Verify
        assertFalse(channel.isOpen(), "First 'FAKE_CLIENT_ID' channel MUST be closed by the broker");
        assertTrue(anotherChannel.isOpen(), "Second 'FAKE_CLIENT_ID' channel MUST be still open");
    }

    @Test
    public void testMessageIdGeneration() {
        for (int i = 0; i < 65_536; i++) {
            int nextPacketId = sut.nextPacketId();
            assertTrue(nextPacketId > 0, "Packet ID must be > 0");
            assertTrue(nextPacketId <= 65_535, "Packet ID must be <= 65_535");
        }
    }

    private SslHandler createFakeSslHandler(Certificate peerCert) throws SSLPeerUnverifiedException {
        SSLEngine mockSslEngine = mock(SSLEngine.class);
        SslHandler sslHandler = new FakeSslHandler(mockSslEngine);

        SSLSession mockSslSession = mock(SSLSession.class);
        when(mockSslEngine.getSession()).thenReturn(mockSslSession);
        when(mockSslSession.getPeerCertificates()).thenReturn(new Certificate[]{peerCert});

        return sslHandler;
    }

    class FakeSslHandler extends SslHandler {
        private ChannelOutboundHandlerAdapter outboundAdapter;

        public FakeSslHandler(SSLEngine engine) {
            super(engine);
            outboundAdapter = new ChannelOutboundHandlerAdapter();
        }

        @Override
        public void bind(ChannelHandlerContext ctx, SocketAddress localAddress, ChannelPromise promise) throws Exception {
            outboundAdapter.bind(ctx, localAddress, promise);
        }

        @Override
        public void connect(ChannelHandlerContext ctx, SocketAddress remoteAddress, SocketAddress localAddress, ChannelPromise promise) throws Exception {
            outboundAdapter.connect(ctx, remoteAddress, localAddress, promise);
        }

        @Override
        public void deregister(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
            outboundAdapter.deregister(ctx, promise);
        }

        @Override
        public void disconnect(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
            outboundAdapter.disconnect(ctx, promise);
        }

        @Override
        public void close(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
            outboundAdapter.close(ctx, promise);
        }

        @Override
        public void read(ChannelHandlerContext ctx) throws Exception {
            outboundAdapter.read(ctx);
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            outboundAdapter.write(ctx, msg, promise);
        }

        @Override
        public void flush(ChannelHandlerContext ctx) throws Exception {
            outboundAdapter.flush(ctx);
        }
    }
}

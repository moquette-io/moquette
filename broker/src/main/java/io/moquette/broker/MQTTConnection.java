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
import io.moquette.broker.security.AuthenticatorRegistry;
import io.moquette.broker.security.ExtendedAuthenticator;
import io.moquette.broker.security.ExtendedAuthenticator.AuthenticatorResult;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.broker.security.PemUtils;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufHolder;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.mqtt.*;
import io.netty.handler.codec.mqtt.MqttMessageBuilders.ConnAckPropertiesBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.StandardCharsets;
import java.security.cert.Certificate;
import java.security.cert.CertificateEncodingException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.net.ssl.SSLPeerUnverifiedException;

import static io.netty.channel.ChannelFutureListener.CLOSE_ON_FAILURE;
import static io.netty.channel.ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE;
import static io.netty.handler.codec.mqtt.MqttConnectReturnCode.*;
import static io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader.from;
import static io.netty.handler.codec.mqtt.MqttQoS.AT_LEAST_ONCE;
import static io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE;

final class MQTTConnection {

    private static final Logger LOG = LoggerFactory.getLogger(MQTTConnection.class);

    static final boolean sessionLoopDebug = Boolean.parseBoolean(System.getProperty("moquette.session_loop.debug", "false"));
    private static final int UNDEFINED_VERSION = -1;

    private enum ConnectionStatus {
        CONNECTING, AUTHENTICATING, AUTHENTICATION_FAILED, AUTHENTICATED, CONNECTED, DISCONNECTED;
    }
    
    final Channel channel;
    private final BrokerConfiguration brokerConfig;
    private final IAuthenticator authenticator;
    private final AuthenticatorRegistry extendedAuthenticators;
    private EnhancedAuthenticatorHandshake authHandshake;
    private final SessionRegistry sessionRegistry;
    private final PostOffice postOffice;
    private final int topicAliasMaximum;
    private volatile boolean connected;
    private final AtomicInteger lastPacketId = new AtomicInteger(0);
    private Session bindedSession;
    private int protocolVersion;
    private Quota receivedQuota;
    private Quota sendQuota;
    private TopicAliasMapping aliasMappings;
    private AtomicReference<MqttConnectMessage> connectMessage = new AtomicReference<>();
    private ConnectionStatus connectionStatus = ConnectionStatus.DISCONNECTED;
    // This is stored because it's used by the Enhanced authentication flow to
    // complete the last part of session setup in the last AUTH message.
    private boolean serverGeneratedClientId = false;

    static final class ErrorCodeException extends Exception {

        private final String hexErrorCode;
        private final MqttReasonCodes.Disconnect errorCode;

        public ErrorCodeException(MqttReasonCodes.Disconnect disconnectError) {
            errorCode = disconnectError;
            hexErrorCode = Integer.toHexString(disconnectError.byteValue());
        }

        public MqttReasonCodes.Disconnect getErrorCode() {
            return errorCode;
        }
    }

    MQTTConnection(Channel channel, BrokerConfiguration brokerConfig, IAuthenticator authenticator,
                   SessionRegistry sessionRegistry, PostOffice postOffice) {
        this(channel, brokerConfig, authenticator, new AuthenticatorRegistry(), sessionRegistry, postOffice);
    }

    MQTTConnection(Channel channel, BrokerConfiguration brokerConfig, IAuthenticator authenticator, 
                   AuthenticatorRegistry extendedAuthenticators,
                   SessionRegistry sessionRegistry, PostOffice postOffice) {
        this.channel = channel;
        this.brokerConfig = brokerConfig;
        this.authenticator = authenticator;
        this.extendedAuthenticators = extendedAuthenticators;
        this.sessionRegistry = sessionRegistry;
        this.postOffice = postOffice;
        this.connected = false;
        this.protocolVersion = UNDEFINED_VERSION;
        this.topicAliasMaximum = brokerConfig.topicAliasMaximum();
    }

    void handleMessage(MqttMessage msg) {
        MqttMessageType messageType = msg.fixedHeader().messageType();
        LOG.debug("Received MQTT message, type: {}", messageType);
        switch (messageType) {
            case CONNECT:
                processConnect((MqttConnectMessage) msg);
                break;
            case SUBSCRIBE:
                processSubscribe((MqttSubscribeMessage) msg);
                break;
            case UNSUBSCRIBE:
                processUnsubscribe((MqttUnsubscribeMessage) msg);
                break;
            case PUBLISH:
                processPublish((MqttPublishMessage) msg);
                break;
            case PUBREC:
                processPubRec(msg);
                break;
            case PUBCOMP:
                processPubComp(msg);
                break;
            case PUBREL:
                processPubRel(msg);
                break;
            case DISCONNECT:
                processDisconnect(msg);
                break;
            case PUBACK:
                processPubAck(msg);
                break;
            case PINGREQ:
                MqttFixedHeader pingHeader = new MqttFixedHeader(MqttMessageType.PINGRESP, false, AT_MOST_ONCE,
                                                                false, 0);
                MqttMessage pingResp = new MqttMessage(pingHeader);
                channel.writeAndFlush(pingResp).addListener(CLOSE_ON_FAILURE);
                break;
            case AUTH:
                processAuth(msg);
                break;
            default:
                LOG.error("Unknown MessageType: {}", messageType);
                break;
        }
    }

    private void processPubComp(MqttMessage msg) {
        final int messageID = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        final String clientID = bindedSession.getClientID();
        this.postOffice.routeCommand(clientID, "PUBCOMP", () -> {
            checkMatchSessionLoop(clientID);
            bindedSession.processPubComp(messageID);
            return null;
        });
    }

    private void processPubRec(MqttMessage msg) {
        final int messageID = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        final String clientID = bindedSession.getClientID();
        this.postOffice.routeCommand(clientID, "PUBREC", () -> {
            checkMatchSessionLoop(clientID);
            bindedSession.processPubRec(messageID);
            return null;
        });
    }

    static MqttMessage pubrel(int messageID) {
        MqttFixedHeader pubRelHeader = new MqttFixedHeader(MqttMessageType.PUBREL, false, AT_LEAST_ONCE, false, 0);
        return new MqttMessage(pubRelHeader, from(messageID));
    }

    private void processPubAck(MqttMessage msg) {
        final int messageID = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        final String clientId = getClientId();
        this.postOffice.routeCommand(clientId, "PUB ACK", () -> {
            checkMatchSessionLoop(clientId);
            bindedSession.pubAckReceived(messageID);
            return null;
        });
    }

    /**
     * Factory method
     * */
    public static Quota createQuota(int receiveMaximum) {
        return new LimitedQuota(receiveMaximum);
    }

    Quota sendQuota() {
        return sendQuota;
    }

    private enum HandshakeResult {AUTHENTICATED, CONTINUE, FAILED}  
    
    // State machine to drive the execution of enhanced authentication flow
    private class EnhancedAuthenticatorHandshake {

        private final String clientId;
        private ExtendedAuthenticator extendedAuthenticator;
        private String authenticationMethodName;

        EnhancedAuthenticatorHandshake(String clientId) {
            this.clientId = clientId;
        }
        
        String getClientId() {
            return clientId;
        }
        
        HandshakeResult processConnectStep(MqttConnectMessage msg) {
            MqttProperties headerProps = msg.variableHeader().properties();
            MqttProperties.StringProperty authenticationMethod = getAuthenticationMethodProperty(headerProps);
            MqttProperties.BinaryProperty authenticationData = authenticationDataProperty(headerProps);

            if (authenticationMethod != null) {
                authenticationMethodName = authenticationMethod.value();
                if (!isSupportedAuthenticationMechanism(authenticationMethodName)) {
                    // If the Server does not support the Authentication Method supplied by the Client, 
                    // it MAY send a CONNACK with a Reason Code of 0x8C (Bad authentication method) or 
                    // 0x87 (Not Authorized) as described in section 4.13 and MUST close the 
                    // Network Connection [MQTT-4.12.0-1].
                    LOG.info("MQTT client ID {} received an authentication method ({}) not supported, rejecting and closing connection", clientId, authenticationMethodName);
                    abortConnection(CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD);
                    return HandshakeResult.FAILED;
                }
                //TODO check authenticationData is non null, if it's null is a protocol error
                
                // starts the authentication flow here and skip the next part of processConnect
                this.extendedAuthenticator = extendedAuthenticators.createByMethodName(authenticationMethodName);
                return runAuthenticatorStep(authenticationData, authenticationMethod);
            } else {
                if (authenticationData != null) {
                    // It is a Protocol Error to include Authentication Data if there is no Authentication Method. [3.1.2.11.10 ]
                    // When a Server detects a Malformed Packet or Protocol Error, and a Reason Code is given in 
                    // the specification, it MUST close the Network Connection [MQTT-4.13.1-1]. 
                    // In the case of an error in a CONNECT packet it MAY send a CONNACK packet containing the Reason Code, 
                    // before closing the Network Connection.
                    LOG.info("MQTT client ID {} received a CONNECT with authentication data but no authentication method, rejecting and closing connection", clientId);
                    abortConnection(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR);
                    return HandshakeResult.FAILED;
                }
            }
            return HandshakeResult.AUTHENTICATED;
        }

        private boolean isSupportedAuthenticationMechanism(String authMethodName) {
            // placeholder later it should check with registered mechanisms.
            return extendedAuthenticators.isMethodSupported(authMethodName);
        }

        HandshakeResult processAuthStep(MqttMessage msg) {
            // TODO precondition to verify: processConnectStep has to be executed
            
            // grab reason code and check it's "Continue authentication"
            final MqttReasonCodeAndPropertiesVariableHeader authVariableHeader = ((MqttReasonCodeAndPropertiesVariableHeader) msg.variableHeader());
            if (authVariableHeader.reasonCode() != MqttReasonCodes.Auth.CONTINUE_AUTHENTICATION.byteValue()) {
                LOG.error("Received AUTH packet without the 'Continue Authentication' reason code for client: {}", clientId);
                brokerDisconnect(MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
                return HandshakeResult.FAILED;
            }
            MqttProperties headerProps = authVariableHeader.properties();
            MqttProperties.StringProperty authenticationMethod = getAuthenticationMethodProperty(headerProps);
            MqttProperties.BinaryProperty authenticationData = authenticationDataProperty(headerProps);

            final String actualMethodName = authenticationMethod.value();
            if (!authenticationMethodName.equals(actualMethodName)) {
                // check that Authentication Method is the one we are processing
                LOG.error("Received AUTH packet with method name not matching the one that initialized the session. " +
                    "Expected {}, received {}, for client {}", authenticationMethodName, actualMethodName, clientId);
                brokerDisconnect(MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
                return HandshakeResult.FAILED;
            }
            
            return runAuthenticatorStep(authenticationData, authenticationMethod);
        }

        private HandshakeResult runAuthenticatorStep(MqttProperties.BinaryProperty authenticationData, 
                                                     MqttProperties.StringProperty authenticationMethod) {
            // pass to the extended authenticator
            final AuthenticatorResult result = extendedAuthenticator.processStep(authenticationData.value());
            if (result.isFailure()) {
                LOG.info("MQTT client ID {} enhanced authentication failed", clientId);
                connectionStatus = ConnectionStatus.AUTHENTICATION_FAILED;
                return HandshakeResult.FAILED;
            }
            if (result.isCompleted()) {
                // proceed with normal CONNECT flow 
                this.extendedAuthenticator = null; // free resources
                return HandshakeResult.AUTHENTICATED;
            } else {
                // send AUTH packet
                sendAuth(authenticationMethod, result, MqttReasonCodes.Auth.CONTINUE_AUTHENTICATION);
                return HandshakeResult.CONTINUE;
            }
        }

        private void sendAuth(MqttProperties.StringProperty authenticationMethod, AuthenticatorResult result, 
                              MqttReasonCodes.Auth returnCode) {
            MqttProperties.BinaryProperty authenticationReplyData =
                new MqttProperties.BinaryProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
                    result.getReplyData());
            final MqttProperties authProperties = new MqttProperties();
            authProperties.add(authenticationMethod);
            authProperties.add(authenticationReplyData);
            MqttMessage authMessage = MqttMessageBuilders.auth()
                .properties(authProperties)
                .reasonCode(returnCode.byteValue())
                .build();
            channel.writeAndFlush(authMessage).addListener(FIRE_EXCEPTION_ON_FAILURE);
        }
    }

    PostOffice.RouteResult processConnect(MqttConnectMessage msg) {
        connectionStatus = ConnectionStatus.CONNECTING;
        String clientId = NettyUtils.clientId(msg);
        final String username = NettyUtils.userName(msg);
        protocolVersion = msg.variableHeader().version();
        LOG.trace("Processing CONNECT message. CId: {} username: {}", clientId, username);

        if (isNotProtocolVersion(msg, MqttVersion.MQTT_3_1) &&
            isNotProtocolVersion(msg, MqttVersion.MQTT_3_1_1) &&
            isNotProtocolVersion(msg, MqttVersion.MQTT_5)
        ) {
            LOG.warn("MQTT protocol version is not valid. CId: {}", clientId);
            abortConnection(CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return PostOffice.RouteResult.failed(clientId);
        }
        
        if (connected) {
            // processing a CONNECT on an already connected channel
            //[MQTT-3.1.0-2] a second CONNECT is a protocol violation
            if (isMqtt3xProtocol(msg)) {
                channel.close().addListener(CLOSE_ON_FAILURE);
            } else {
                // it an MQTT 5 CONNECT
                final ConnAckPropertiesBuilder builder = prepareConnAckPropertiesBuilder(false, clientId);
                builder.reasonString("Received second CONNECT on already connected channel");
                abortConnectionV5(CONNECTION_REFUSED_PROTOCOL_ERROR, builder);
            }
            return PostOffice.RouteResult.failed(clientId);
        }
        
        final boolean cleanSession = msg.variableHeader().isCleanSession();
        if (clientId == null || clientId.isEmpty()) {
            if (!isProtocolVersion(MqttVersion.MQTT_5)) {
                if (!brokerConfig.isAllowZeroByteClientId()) {
                    LOG.info("Broker doesn't permit MQTT empty client ID. Username: {}", username);
                    abortConnection(CONNECTION_REFUSED_IDENTIFIER_REJECTED);
                    return PostOffice.RouteResult.failed(clientId);
                }

                if (!cleanSession) {
                    LOG.info("MQTT client ID cannot be empty for persistent session. Username: {}", username);
                    abortConnection(CONNECTION_REFUSED_IDENTIFIER_REJECTED);
                    return PostOffice.RouteResult.failed(clientId);
                }
            }

            // Generating client id.
            clientId = UUID.randomUUID().toString().replace("-", "");
            serverGeneratedClientId = true;
            LOG.debug("Client has connected with integration generated id: {}, username: {}", clientId, username);
        }

        sendQuota = retrieveSendQuota(msg);
        connectMessage.set(msg);
        connectionStatus = ConnectionStatus.AUTHENTICATING;
        if (isProtocolVersion(msg, MqttVersion.MQTT_5)) {
            this.authHandshake = new EnhancedAuthenticatorHandshake(clientId);
            HandshakeResult handshakeResult = authHandshake.processConnectStep(msg);
            switch (handshakeResult) {
                case FAILED:
                    abortConnection(CONNECTION_REFUSED_NOT_AUTHORIZED_5);
                    return PostOffice.RouteResult.failed(clientId);
                case CONTINUE:
                    this.connectMessage.set(msg);
                    // the remaining part of authentication happen with AUTH message
                    return PostOffice.RouteResult.success(clientId, CompletableFuture.completedFuture(null));
                case AUTHENTICATED:
                    // continue with the remaining part of the CONNECT processing
                    break;
            }
            authHandshake = null;
            
            if (!login(msg, clientId)) {
                final ConnAckPropertiesBuilder builder = prepareConnAckPropertiesBuilder(false, clientId);
                builder.reasonString("User credentials provided are not recognized as valid");
                abortConnectionV5(CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD, builder);
                connectionStatus = ConnectionStatus.AUTHENTICATION_FAILED;

                channel.close().addListener(CLOSE_ON_FAILURE);
                return PostOffice.RouteResult.failed(clientId);
            }
        } else {
            if (!login(msg, clientId)) {
                abortConnection(CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
                connectionStatus = ConnectionStatus.AUTHENTICATION_FAILED;
                
                channel.close().addListener(CLOSE_ON_FAILURE);
                return PostOffice.RouteResult.failed(clientId);
            }
        }

        connectionStatus = ConnectionStatus.AUTHENTICATED;

        return completeSessionCreationFromConnect(msg, clientId);
    }

    private PostOffice.RouteResult completeSessionCreationFromConnect(MqttConnectMessage msg, String clientId) {
        return completeSessionCreationFromAuth(msg, clientId, null);
    }

    private PostOffice.RouteResult completeSessionCreationFromAuth(MqttConnectMessage msg, String clientId, String authMethodName) {
        return completeSessionCreation(msg, clientId, authMethodName);
    }
    
    private PostOffice.RouteResult completeSessionCreation(MqttConnectMessage msg, String clientId,
                                                           String authMethodName) {
        // initialize topic alias mapping
        if (isProtocolVersion(MqttVersion.MQTT_5)) {
            aliasMappings = new TopicAliasMapping();
        }

        receivedQuota = createQuota(brokerConfig.receiveMaximum());

        final String sessionId = clientId;
        return postOffice.routeCommand(clientId, "CONN", () -> {
            checkMatchSessionLoop(sessionId);
            executeConnect(MQTTConnection.this.connectMessage.get(), sessionId, serverGeneratedClientId, authMethodName);
            // free the CONNECT message reference kept alive till now.
            MQTTConnection.this.connectMessage.set(null);
            connectionStatus = ConnectionStatus.CONNECTED;
            return null;
        });
    }

    private static MqttProperties.StringProperty getAuthenticationMethodProperty(MqttProperties authVariableHeader) {
        return (MqttProperties.StringProperty) authVariableHeader
            .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value());
    }

    private static MqttProperties.BinaryProperty authenticationDataProperty(MqttProperties authVariableHeader) {
        return (MqttProperties.BinaryProperty) authVariableHeader
            .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value());
    }

    private Quota retrieveSendQuota(MqttConnectMessage msg) {
        if (isProtocolVersion(msg, MqttVersion.MQTT_3_1) || isProtocolVersion(msg, MqttVersion.MQTT_3_1_1)) {
            // for protocol versions that didn't define explicit
            // the receiver maximum and without specification of flow control
            // define one by the default.
            return createQuota(BrokerConstants.INFLIGHT_WINDOW_SIZE);
        }

        MqttProperties.IntegerProperty receiveMaximumProperty = (MqttProperties.IntegerProperty) msg.variableHeader()
            .properties()
            .getProperty(MqttProperties.MqttPropertyType.RECEIVE_MAXIMUM.value());
        if (receiveMaximumProperty == null) {
            return createQuota(BrokerConstants.RECEIVE_MAXIMUM);
        }
        return createQuota(receiveMaximumProperty.value());
    }

    // only for test
    void assignSendQuota(Quota quota) {
        this.sendQuota = quota;
    }

    private void checkMatchSessionLoop(String clientId) {
        if (!sessionLoopDebug) {
            return;
        }
        final String currentThreadName = Thread.currentThread().getName();
        final String expectedThreadName = postOffice.sessionLoopThreadName(clientId);
        if (!expectedThreadName.equals(currentThreadName)) {
            throw new IllegalStateException("Expected to be executed on thread " + expectedThreadName + " but running on " + currentThreadName + ". This means a programming error");
        }
    }

    /**
     * Invoked by the Session's event loop.
     * */
    private void executeConnect(MqttConnectMessage msg, String clientId, boolean serverGeneratedClientId,
                                String authMethodName) {
        if (isProtocolVersion(msg, MqttVersion.MQTT_5)) {
            // if MQTT5 validate the payload of the will
            boolean hasPayloadFormatIndicator = extractWillPayloadFormatIndicator(msg.payload().willProperties());
            if (hasPayloadFormatIndicator) {
                byte[] willPayload = msg.payload().willMessageInBytes();
                boolean validWillPayload = checkUTF8Validity(willPayload);
                if (!validWillPayload) {
                    final ConnAckPropertiesBuilder builder = prepareConnAckPropertiesBuilder(false, clientId);
                    builder.reasonString("Not UTF8 payload in Will");
                    abortConnectionV5(CONNECTION_REFUSED_PAYLOAD_FORMAT_INVALID, builder);
                    return;
                }
            }
        }

        final SessionRegistry.SessionCreationResult result;
        try {
            LOG.trace("Binding MQTTConnection to session");
            result = sessionRegistry.createOrReopenSession(msg, clientId, this.getUsername());
            result.session.bind(this);
            bindedSession = result.session;
        } catch (SessionCorruptedException scex) {
            LOG.warn("MQTT session for client ID {} cannot be created", clientId);
            if (isProtocolVersion(msg, MqttVersion.MQTT_5)) {
                final ConnAckPropertiesBuilder builder = prepareConnAckPropertiesBuilder(false, clientId);
                builder.reasonString("Error creating the session, retry later");
                abortConnectionV5(CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID, builder);
            } else {
                abortConnection(CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            }
            return;
        }
        NettyUtils.clientID(channel, clientId);

        final boolean msgCleanSessionFlag = msg.variableHeader().isCleanSession();
        // [MQTT-3.2.2-2, MQTT-3.2.2-3, MQTT-3.2.2-6]
        boolean isSessionAlreadyPresent = !msgCleanSessionFlag && result.alreadyStored;
        final String clientIdUsed = clientId;
        final MqttMessageBuilders.ConnAckBuilder connAckBuilder = MqttMessageBuilders.connAck()
            .returnCode(CONNECTION_ACCEPTED)
            .sessionPresent(isSessionAlreadyPresent);
        if (isProtocolVersion(msg, MqttVersion.MQTT_5)) {
            // set properties for MQTT 5
            ConnAckPropertiesBuilder connAckPropertiesBuilder = prepareConnAckPropertiesBuilder(serverGeneratedClientId, clientId);
            if (isNeedResponseInformation(msg)) {
                // the responder and requested access to the topic are already configured during session creation
                // in SessionRegistry
                connAckPropertiesBuilder.responseInformation("/reqresp/response/" + clientId);
            }

            if (receivedQuota.hasLimit()) {
                connAckPropertiesBuilder.receiveMaximum(receivedQuota.getMaximum());
            }

            if (topicAliasMaximum != BrokerConstants.DISABLED_TOPIC_ALIAS) {
                connAckPropertiesBuilder.topicAliasMaximum(topicAliasMaximum);
            }

            if (brokerConfig.getServerKeepAlive().isPresent()) {
                connAckPropertiesBuilder.serverKeepAlive(brokerConfig.getServerKeepAlive().get());
            }

            if (authMethodName != null && !authMethodName.isEmpty()) {
                connAckPropertiesBuilder.authenticationMethod(authMethodName);
            }

            final MqttProperties ackProperties = connAckPropertiesBuilder.build();
            connAckBuilder.properties(ackProperties);
        }
        final MqttConnAckMessage ackMessage = connAckBuilder.build();
        channel.writeAndFlush(ackMessage).addListener(new ChannelFutureListener() {
            @Override
            public void operationComplete(ChannelFuture future) throws Exception {
                if (future.isSuccess()) {
                    LOG.trace("CONNACK sent, channel: {}", channel);
                    if (!result.session.completeConnection()) {
                        // send DISCONNECT and close the channel
                        final MqttMessage disconnectMsg = MqttMessageBuilders.disconnect().build();
                        channel.writeAndFlush(disconnectMsg).addListener(CLOSE);
                        LOG.warn("CONNACK is sent but the session created can't transition in CONNECTED state");
                    } else {
                        connected = true;
                        // OK continue with sending queued messages and normal flow

                        postOffice.wipeExistingScheduledWill(clientIdUsed);

                        if (result.mode == SessionRegistry.CreationModeEnum.REOPEN_EXISTING) {
                            final Session session = result.session;
                            postOffice.routeCommand(session.getClientID(), "sendOfflineMessages", () -> {
                                session.reconnectSession();
                                return null;
                            });
                        }

                        initializeKeepAliveTimeout(channel, msg, clientIdUsed);
                        if (isNotProtocolVersion(msg, MqttVersion.MQTT_5)) {
                            // In MQTT5 MQTT-4.4.0-1 avoid retries messages on timer base.
                            setupInflightResender(channel);
                        }

                        postOffice.dispatchConnection(msg, remoteAddress());
                        LOG.trace("dispatch connection: {}", msg);
                    }
                } else {
                    // here the session should still be in CONNECTING state
                    sessionRegistry.connectionClosed(bindedSession);
                    LOG.error("CONNACK send failed, cleanup session and close the connection", future.cause());
                    channel.close();
                }

            }
        });
    }

    /**
     * @return true iff message contains property REQUEST_RESPONSE_INFORMATION and is positive.
     * */
    static boolean isNeedResponseInformation(MqttConnectMessage msg) {
        MqttProperties.IntegerProperty requestRespInfo = (MqttProperties.IntegerProperty) msg.variableHeader()
            .properties()
            .getProperty(MqttProperties.MqttPropertyType.REQUEST_RESPONSE_INFORMATION.value());
        return requestRespInfo != null && requestRespInfo.value() >= 1;
    }

    /**
     * @return the value of the Payload Format Indicator property from Will specification.
     * */
    private static boolean extractWillPayloadFormatIndicator(MqttProperties mqttProperties) {
        final MqttProperties.MqttProperty<Integer> payloadFormatIndicatorProperty =
            mqttProperties.getProperty(MqttProperties.MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value());
        boolean hasPayloadFormatIndicator = false;
        if (payloadFormatIndicatorProperty != null) {
            int payloadFormatIndicator = payloadFormatIndicatorProperty.value();
            hasPayloadFormatIndicator = payloadFormatIndicator == 1;
        }
        return hasPayloadFormatIndicator;
    }

    private static boolean checkUTF8Validity(byte[] rawBytes) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();
        try {
            decoder.decode(ByteBuffer.wrap(rawBytes));
        } catch (CharacterCodingException ex) {
            return false;
        }
        return true;
    }

    private ConnAckPropertiesBuilder prepareConnAckPropertiesBuilder(boolean serverGeneratedClientId, String clientId) {
        final ConnAckPropertiesBuilder builder = new ConnAckPropertiesBuilder();
        // default maximumQos is 2, [MQTT-3.2.2-10]
        // unlimited maximumPacketSize inside however the protocol limit
        if (serverGeneratedClientId) {
            builder.assignedClientId(clientId);
        }

        builder
            .sessionExpiryInterval(BrokerConstants.INFINITE_SESSION_EXPIRY)
            .retainAvailable(true)
            .wildcardSubscriptionAvailable(true)
            .subscriptionIdentifiersAvailable(true)
            .sharedSubscriptionAvailable(true);
        return builder;
    }

    private void setupInflightResender(Channel channel) {
        channel.pipeline()
            .addFirst("inflightResender", new InflightResender(5_000, TimeUnit.MILLISECONDS));
    }

    private void initializeKeepAliveTimeout(Channel channel, MqttConnectMessage msg, String clientId) {
        int keepAlive = msg.variableHeader().keepAliveTimeSeconds();

        // force server keep alive if configured
        if (brokerConfig.getServerKeepAlive().isPresent()) {
            int serverKeepAlive = brokerConfig.getServerKeepAlive().get();
            LOG.info("Forcing server keep alive ({}) over client selection ({})", serverKeepAlive, keepAlive);
            keepAlive = serverKeepAlive;
        }
        NettyUtils.keepAlive(channel, keepAlive);
        NettyUtils.cleanSession(channel, msg.variableHeader().isCleanSession());
        NettyUtils.clientID(channel, clientId);
        int idleTime = Math.round(keepAlive * 1.5f);
        setIdleTime(channel.pipeline(), idleTime);

        LOG.debug("Connection has been configured CId={}, keepAlive={}, removeTemporaryQoS2={}, idleTime={}",
            clientId, keepAlive, msg.variableHeader().isCleanSession(), idleTime);
    }

    private void setIdleTime(ChannelPipeline pipeline, int idleTime) {
        if (pipeline.names().contains("idleStateHandler")) {
            pipeline.remove("idleStateHandler");
        }
        pipeline.addFirst("idleStateHandler", new IdleStateHandler(idleTime, 0, 0));
    }

    private static boolean isNotProtocolVersion(MqttConnectMessage msg, MqttVersion version) {
        return !isProtocolVersion(msg, version);
    }

    private static boolean isProtocolVersion(MqttConnectMessage msg, MqttVersion version) {
        return msg.variableHeader().version() == version.protocolLevel();
    }

    private boolean isProtocolVersion(MqttVersion version) {
        return protocolVersion == version.protocolLevel();
    }
    
    private boolean isMqtt3xProtocol(MqttConnectMessage connectMessage) {
        return isProtocolVersion(connectMessage, MqttVersion.MQTT_3_1) ||
            isProtocolVersion(connectMessage, MqttVersion.MQTT_3_1_1);
    }

    private void abortConnection(MqttConnectReturnCode returnCode) {
        MqttConnAckMessage badProto = MqttMessageBuilders.connAck()
            .returnCode(returnCode)
            .sessionPresent(false).build();
        channel.writeAndFlush(badProto).addListener(FIRE_EXCEPTION_ON_FAILURE);
        channel.close().addListener(CLOSE_ON_FAILURE);
    }

    private void abortConnectionV5(MqttConnectReturnCode returnCode, ConnAckPropertiesBuilder propertiesBuilder) {
        MqttConnAckMessage badProto = MqttMessageBuilders.connAck()
            .returnCode(returnCode)
            .properties(propertiesBuilder.build())
            .sessionPresent(false).build();
        channel.writeAndFlush(badProto).addListener(FIRE_EXCEPTION_ON_FAILURE);
        channel.close().addListener(CLOSE_ON_FAILURE);
    }

    private boolean login(MqttConnectMessage msg, final String clientId) {
        String userName = null;
        byte[] pwd = null;

        if (msg.variableHeader().hasUserName()) {
            userName = msg.payload().userName();
            // MQTT 3.1.2.9 does not mandate that there is a password - let the authenticator determine if it's needed
            if (msg.variableHeader().hasPassword()) {
                pwd = msg.payload().passwordInBytes();
            }
        }

        if (brokerConfig.isPeerCertificateAsUsername()) {
            // Use peer cert as username
            userName = readClientProvidedCertificates(clientId);
        }

        if (userName == null || userName.isEmpty()) {
            if (brokerConfig.isAllowAnonymous()) {
                return true;
            } else {
                LOG.info("Client didn't supply any credentials and MQTT anonymous mode is disabled. CId={}", clientId);
                return false;
            }
        }

        if (!authenticator.checkValid(clientId, userName, pwd)) {
            LOG.info("Authenticator has rejected the MQTT credentials CId={}, username={}", clientId, userName);
            return false;
        }
        NettyUtils.userName(channel, userName);
        return true;
    }

    private String readClientProvidedCertificates(String clientId) {
        try {
            SslHandler sslhandler = (SslHandler) channel.pipeline().get("ssl");
            if (sslhandler != null) {
                Certificate[] certificateChain = sslhandler.engine().getSession().getPeerCertificates();
                return PemUtils.certificatesToPem(certificateChain);
            }
        } catch (SSLPeerUnverifiedException e) {
            LOG.debug("No peer cert provided. CId={}", clientId);
        } catch (CertificateEncodingException | IOException e) {
            LOG.warn("Unable to decode client certificate. CId={}", clientId);
        }
        return null;
    }

    void handleConnectionLost() {
        final String clientID = NettyUtils.clientID(channel);
        if (clientID == null || clientID.isEmpty()) {
            return;
        }
        // this must not be done on the netty thread
        LOG.debug("Notifying connection lost event");
        postOffice.routeCommand(clientID, "CONN LOST", () -> {
            checkMatchSessionLoop(clientID);
            if (isBoundToSession() || isSessionUnbound()) {
                LOG.debug("Cleaning {}", clientID);
                processConnectionLost(clientID);
            } else {
                LOG.debug("NOT Cleaning {}, bound to other connection.", clientID);
            }
            return null;
        });
    }

    // Invoked when a TCP connection drops and not when a client send DISCONNECT and close.
    private void processConnectionLost(String clientID) {
        if (bindedSession.hasWill()) {
            postOffice.fireWill(bindedSession);
        }
        if (bindedSession.connected()) {
            LOG.debug("Closing session on connectionLost {}", clientID);
            sessionRegistry.connectionClosed(bindedSession);
            connected = false;
        }
        //dispatch connection lost to intercept.
        String userName = NettyUtils.userName(channel);
        postOffice.dispatchConnectionLost(clientID,userName);
        LOG.trace("dispatch disconnection: userName={}", userName);
    }

    boolean isConnected() {
        return connected;
    }

    void dropConnection() {
        channel.close().addListener(FIRE_EXCEPTION_ON_FAILURE);
    }

    void processAuth(MqttMessage msg) {
        if (this.connectionStatus != ConnectionStatus.AUTHENTICATING) {
            // processing AUTH without a proper CONNECT message, this can be seen as a protocol error
            LOG.error("Received AUTH packet without a CONNECT");
            abortConnection(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR);
            return;
        }
        
        if (this.authHandshake == null) {
            throw new IllegalStateException("MQTTConnection.authHandshake field MUST be valued when processing an AUTH, this is a programming error");
        }
        
        final String clientId = authHandshake.getClientId();
        HandshakeResult handshakeResult = authHandshake.processAuthStep(msg);
        switch (handshakeResult) {
            case FAILED:
                // TODO send a negative CONNACK 
                brokerDisconnect(MqttReasonCodes.Disconnect.NOT_AUTHORIZED);
                return;
            case CONTINUE:
                // the remaining part of authentication happen with another AUTH message
                // the reply message is already sent by EnhancedAuthenticatorHandshake
                return;
            case AUTHENTICATED:
                // continue with the remaining part of the CONNECT processing
                break;
        }
        
        if (this.connectMessage.get() == null) {
            // This is a programming BUG, if connection is MQTT5 and it's executing enhanced authentication flow
            // then connectMessage has to be stored to be able to complete the last step of connection flow.
            throw new IllegalStateException("MQTTConnection.connectMessage field MUST be valued, this is a programming error");
        }
        
        connectionStatus = ConnectionStatus.AUTHENTICATED;
        String authenticationMethodName = authHandshake.authenticationMethodName;
        authHandshake = null;

        completeSessionCreationFromAuth(this.connectMessage.get(), clientId, authenticationMethodName);
    } 
    
    PostOffice.RouteResult processDisconnect(MqttMessage msg) {
        final String clientID = NettyUtils.clientID(channel);
        LOG.trace("Start DISCONNECT");
        if (!connected) {
            LOG.info("DISCONNECT received on already closed connection");
            return PostOffice.RouteResult.success(clientID, CompletableFuture.completedFuture(null));
        }

        return this.postOffice.routeCommand(clientID, "DISCONN", () -> {
            checkMatchSessionLoop(clientID);
            if (!isBoundToSession()) {
                LOG.debug("NOT processing disconnect {}, not bound.", clientID);
                return null;
            }
            if (isProtocolVersion5()) {
                MqttReasonCodeAndPropertiesVariableHeader disconnectHeader = (MqttReasonCodeAndPropertiesVariableHeader) msg.variableHeader();
                if (disconnectHeader.reasonCode() != MqttReasonCodes.Disconnect.NORMAL_DISCONNECT.byteValue()) {
                    // handle the will
                    if (bindedSession.hasWill()) {
                        postOffice.fireWill(bindedSession);
                    }
                }
            }
            LOG.debug("Closing session on disconnect {}", clientID);
            sessionRegistry.connectionClosed(bindedSession);
            connected = false;
            protocolVersion = UNDEFINED_VERSION;
            channel.close().addListener(FIRE_EXCEPTION_ON_FAILURE);
            String userName = NettyUtils.userName(channel);
            postOffice.clientDisconnected(clientID, userName);
            LOG.trace("dispatch disconnection userName={}", userName);
            return null;
        });
    }

    boolean isProtocolVersion5() {
        return protocolVersion == MqttVersion.MQTT_5.protocolLevel();
    }

    PostOffice.RouteResult processSubscribe(MqttSubscribeMessage msg) {
        final String clientID = NettyUtils.clientID(channel);
        if (!connected) {
            LOG.warn("SUBSCRIBE received on already closed connection");
            dropConnection();
            return PostOffice.RouteResult.success(clientID, CompletableFuture.completedFuture(null));
        }
        
        if (checkIfAnyFilterInSubscriptionIsOversized(msg)) {
            LOG.warn("SUBSCRIBE received topic deeper than {}", BrokerConstants.MAX_TOPIC_DEPTH);
            dropConnection();
            return PostOffice.RouteResult.success(clientID, CompletableFuture.completedFuture(null));
        }
        
        final String username = NettyUtils.userName(channel);
        return postOffice.routeCommand(clientID, "SUB", () -> {
            checkMatchSessionLoop(clientID);
            if (isBoundToSession())
                postOffice.subscribeClientToTopics(msg, clientID, username, this);
            return null;
        });
    }

    /**
     * A QoS1/2 PUBLISH on a reserved ($) topic is dropped but still answered, as a not authorized PUBLISH is
     * ([MQTT-3.3.5-2] (3.1.1), [MQTT-3.3.4-1] (5.0)), else the client keeps it in flight. Answered from the
     * session loop to stay ordered after earlier acknowledgements.
     */
    private PostOffice.RouteResult refuseReservedTopicPublish(String clientId, MqttQoS qos, int messageID) {
        if (qos == AT_MOST_ONCE) {
            return PostOffice.RouteResult.failed(clientId);
        }
        return postOffice.routeCommand(clientId, "PUB reserved topic", () -> {
            checkMatchSessionLoop(clientId);
            if (!isBoundToSession()) {
                return null;
            }
            if (qos == AT_LEAST_ONCE) {
                if (isProtocolVersion5()) {
                    sendPubAck(messageID, MqttReasonCodes.PubAck.TOPIC_NAME_INVALID);
                } else {
                    sendPubAck(messageID);
                }
            } else {
                if (isProtocolVersion5()) {
                    // reason code >= 0x80 ends the QoS2 flow, no PUBREL follows
                    sendPubRec(messageID, MqttReasonCodes.PubRec.TOPIC_NAME_INVALID);
                } else if (receivedQuota.hasFreeSlots()) {
                    // the PUBREL that follows releases a slot, as for any other QoS2 PUBLISH
                    receivedQuota.consumeSlot();
                    sendPubRec(messageID);
                } else {
                    // quota exceeded: close the connection; MQTT3 has no server DISCONNECT, the connection loss
                    // closes the session and publishes the will
                    LOG.warn("Client {} exceeded the quota {} processing QoS2, disconnecting it", clientId,
                        receivedQuota);
                    dropConnection();
                }
            }
            return null;
        });
    }

    /**
     * Refuses a QoS2 PUBLISH the session already stored. A PUBREC with an error code ends the flow (MQTT5
     * 4.3.3): no PUBREL will release the stored message and the receive slot, so they are released here.
     */
    void refuseQos2Publish(int messageID, MqttReasonCodes.PubRec reasonCode) {
        final String clientId = getClientId();
        postOffice.routeCommand(clientId, "PUBREC refused", () -> {
            checkMatchSessionLoop(clientId);
            if (!isBoundToSession()) {
                // the session is bound elsewhere now: a PUBREL or its cleanup releases the stored message
                return null;
            }
            bindedSession.receivedPubRelQos2(messageID);
            // before the PUBREC: the client may reuse the slot as soon as it receives it
            receivedQuota.releaseSlot();
            sendPubRec(messageID, reasonCode);
            return null;
        });
    }

    private boolean checkIfAnyFilterInSubscriptionIsOversized(MqttSubscribeMessage msg) {
        return msg.payload().topicSubscriptions().stream()
            .map(MqttTopicSubscription::topicFilter)
            .mapToInt(MQTTConnection::estimateTopicsDepth)
            .anyMatch(len -> len > BrokerConstants.MAX_TOPIC_DEPTH);
    }

    private boolean checkIfAnyFilterInSubscriptionIsOversized(MqttPublishMessage msg) {
        String topicName = msg.variableHeader().topicName();
        return estimateTopicsDepth(topicName) > BrokerConstants.MAX_TOPIC_DEPTH;
    }

    private static int estimateTopicsDepth(String topicName) {
        return topicName.split("/").length + 1;
    }

    void sendSubAckMessage(int messageID, MqttSubAckMessage ackMessage) {
        LOG.trace("Sending SUBACK response messageId: {}", messageID);
        channel.writeAndFlush(ackMessage).addListener(FIRE_EXCEPTION_ON_FAILURE);
    }

    private void processUnsubscribe(MqttUnsubscribeMessage msg) {
        List<String> topics = msg.payload().topics();
        final String clientID = NettyUtils.clientID(channel);
        final int messageId = msg.variableHeader().messageId();

        postOffice.routeCommand(clientID, "UNSUB", () -> {
            checkMatchSessionLoop(clientID);
            if (!isBoundToSession())
                return null;
            LOG.trace("Processing UNSUBSCRIBE message. topics: {}", topics);
            postOffice.unsubscribe(topics, this, messageId);
            return null;
        });
    }

    void sendUnsubAckMessage(List<String> topics, String clientID, int messageID) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.UNSUBACK, false, AT_MOST_ONCE,
            false, 0);
        final MqttUnsubAckMessage ackMessage;
        if (isProtocolVersion5()) {
            // adds the unsubscribe reason codes in the payload
            MqttUnsubAckPayload payload = new MqttUnsubAckPayload(MqttReasonCodes.UnsubAck.SUCCESS.byteValue());
            ackMessage = new MqttUnsubAckMessage(fixedHeader, from(messageID), payload);
        } else {
            ackMessage = new MqttUnsubAckMessage(fixedHeader, from(messageID));
        }

        LOG.trace("Sending UNSUBACK message. messageId: {}, topics: {}", messageID, topics);
        channel.writeAndFlush(ackMessage).addListener(FIRE_EXCEPTION_ON_FAILURE);
        LOG.trace("Client unsubscribed from topics <{}>", topics);
    }

    PostOffice.RouteResult processPublish(MqttPublishMessage msg) {
        final MqttQoS qos = msg.fixedHeader().qosLevel();
        final String username = NettyUtils.userName(channel);
        final String topicName = msg.variableHeader().topicName();
        final String clientId = getClientId();
        final int messageID = msg.variableHeader().packetId();
        LOG.trace("Processing PUBLISH message, topic: {}, messageId: {}, qos: {}", topicName, messageID, qos);
        Topic topic = new Topic(topicName);

        if (isProtocolVersion5()) {
            MqttProperties.MqttProperty topicAlias = msg.variableHeader()
                .properties().getProperty(MqttProperties.MqttPropertyType.TOPIC_ALIAS.value());
            if (topicAlias != null) {
                try {
                    Optional<String> mappedTopicName = updateAndMapTopicAlias((MqttProperties.IntegerProperty) topicAlias, topicName);
                    final String translatedTopicName = mappedTopicName.orElse(topicName);
                    msg = copyPublishMessageExceptTopicAlias(msg, translatedTopicName, messageID);
                    topic = new Topic(translatedTopicName);
                } catch (ErrorCodeException e) {
                    brokerDisconnect(e.getErrorCode());
                    disconnectSession();
                    dropConnection();
                    return PostOffice.RouteResult.failed(clientId);
                }
            }
        }

        if (!topic.isValid()) {
            LOG.debug("Drop connection because of invalid topic format");
            dropConnection();
        }

        if (!topic.isEmpty() && topic.headToken().isReserved()) {
            LOG.warn("Avoid to publish on topic which contains reserved topic (starts with $)");
            return refuseReservedTopicPublish(clientId, qos, messageID);
        }

        final Instant expiry = extractExpiryFromProperty(msg);

        // retain else msg is cleaned by the NewNettyMQTTHandler and is not available
        // in execution by SessionEventLoop
        Utils.retain(msg, PostOffice.BT_PUB_IN);
        final MqttPublishMessage finalMsg = msg;

        if (checkIfAnyFilterInSubscriptionIsOversized(msg)) {
            LOG.warn("PUBLISH received topic deeper than {}", BrokerConstants.MAX_TOPIC_DEPTH);
            dropConnection();
            return PostOffice.RouteResult.success(clientId, CompletableFuture.completedFuture(null));
        }
        
        switch (qos) {
            case AT_MOST_ONCE:
                return postOffice.routeCommand(clientId, "PUB QoS0", () -> {
                    checkMatchSessionLoop(clientId);
                    if (!isBoundToSession()) {
                        return null;
                    }
                    postOffice.receivedPublishQos0(this, username, clientId, finalMsg, expiry);
                    return null;
                }).ifFailed(() -> Utils.release(finalMsg, PostOffice.BT_PUB_IN + " - failed"));
            case AT_LEAST_ONCE:
                if (!receivedQuota.hasFreeSlots()) {
                    LOG.warn("Client {} exceeded the quota {} processing QoS1, disconnecting it", clientId, receivedQuota);
                    Utils.release(msg, PostOffice.BT_PUB_IN + " - QoS1 exceeded quota");
                    brokerDisconnect(MqttReasonCodes.Disconnect.RECEIVE_MAXIMUM_EXCEEDED);
                    disconnectSession();
                    dropConnection();
                    return null;
                }

                return postOffice.routeCommand(clientId, "PUB QoS1", () -> {
                    checkMatchSessionLoop(clientId);
                    if (!isBoundToSession())
                        return null;
                    receivedQuota.consumeSlot();
                    postOffice.receivedPublishQos1(this, username, messageID, finalMsg, expiry)
                        .completableFuture().thenRun(() -> {
                            receivedQuota.releaseSlot();
                        });
                    return null;
                }).ifFailed(() -> Utils.release(finalMsg, PostOffice.BT_PUB_IN + " - failed"));
            case EXACTLY_ONCE: {
                if (!receivedQuota.hasFreeSlots()) {
                    LOG.warn("Client {} exceeded the quota {} processing QoS2, disconnecting it", clientId, receivedQuota);
                    Utils.release(finalMsg, PostOffice.BT_PUB_IN + " - phase 1 QoS2 exceeded quota");
                    brokerDisconnect(MqttReasonCodes.Disconnect.RECEIVE_MAXIMUM_EXCEEDED);
                    disconnectSession();
                    dropConnection();
                    return null;
                }

                final PostOffice.RouteResult firstStepResult = postOffice.routeCommand(clientId, "PUB QoS2", () -> {
                    checkMatchSessionLoop(clientId);
                    if (!isBoundToSession())
                        return null;
                    bindedSession.receivedPublishQos2(messageID, finalMsg);
                    receivedQuota.consumeSlot();
                    return null;
                });
                if (!firstStepResult.isSuccess()) {
                    Utils.release(msg, PostOffice.BT_PUB_IN + " - failed");
                    LOG.trace("Failed to enqueue PUB QoS2 to session loop for {}", clientId);
                    return firstStepResult;
                }
                firstStepResult.completableFuture().thenRun(() ->
                    postOffice.receivedPublishQos2(this, finalMsg, username, expiry).completableFuture()
                );
                return firstStepResult;
            }
            default:
                LOG.error("Unknown QoS-Type:{}", qos);
                return PostOffice.RouteResult.failed(clientId, "Unknown QoS-");
        }
    }

    private Optional<String> updateAndMapTopicAlias(MqttProperties.IntegerProperty topicAlias, String topicName) throws ErrorCodeException {
        if (topicAliasMaximum == BrokerConstants.DISABLED_TOPIC_ALIAS) {
            // client is sending a topic alias when the feature was disabled form the server
            LOG.info("Dropping connection {}, received a PUBLISH with topic alias while the feature is not enaled on the broker", channel);
            throw new ErrorCodeException(MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
        }
        MqttProperties.IntegerProperty topicAliasTyped = topicAlias;
        if (topicAliasTyped.value() == 0 || topicAliasTyped.value() > topicAliasMaximum) {
            // invalid topic alias value
            LOG.info("Dropping connection {}, received a topic alias ({}) outside of range (0..{}]",
                channel, topicAliasTyped.value(), topicAliasMaximum);
            throw new ErrorCodeException(MqttReasonCodes.Disconnect.TOPIC_ALIAS_INVALID);
        }

        Optional<String> mappedTopicName = aliasMappings.topicFromAlias(topicAliasTyped.value());
        if (mappedTopicName.isPresent()) {
            // already established a mapping for the Topic Alias
            if (topicName != null) {
                // contains a topic name then update the mapping
                aliasMappings.update(topicName, topicAliasTyped.value());
            }
        } else {
            // does not already have a mapping for this Topic Alias
            if (topicName.isEmpty()) {
                // protocol error, not present mapping, topic alias is present and no topic name
                throw new ErrorCodeException(MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
            }
            // update the mapping
            aliasMappings.update(topicName, topicAliasTyped.value());
        }
        return mappedTopicName;
    }

    private static MqttPublishMessage copyPublishMessageExceptTopicAlias(MqttPublishMessage msg, String translatedTopicName, int messageID) {
        // Replace the topicName with the one retrieved and remove the topic alias property
        // to avoid to forward or store.
        final MqttProperties rewrittenProps = new MqttProperties();
        for (MqttProperties.MqttProperty property : msg.variableHeader().properties().listAll()) {
            if (property.propertyId() == MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()) {
                continue;
            }
            rewrittenProps.add(property);
        }

        MqttPublishVariableHeader rewrittenVariableHeader =
            new MqttPublishVariableHeader(translatedTopicName, messageID, rewrittenProps);
        return new MqttPublishMessage(msg.fixedHeader(), rewrittenVariableHeader, msg.payload());
    }

    private Instant extractExpiryFromProperty(MqttPublishMessage msg) {
        MqttProperties.MqttProperty expiryProp = msg.variableHeader()
            .properties()
            .getProperty(MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value());
        if (expiryProp == null) {
            // publish message doesn't contain the expiry property, leave it as it is.
            return Instant.MAX;
        }
        Integer expirySeconds = ((MqttProperties.IntegerProperty) expiryProp).value();

        return Instant.now().plusSeconds(expirySeconds);
    }

    void sendPubRec(int messageID) {
        LOG.trace("sendPubRec invoked, messageID: {}", messageID);
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBREC, false, AT_MOST_ONCE,
            false, 0);
        MqttPubAckMessage pubRecMessage = new MqttPubAckMessage(fixedHeader, from(messageID));
        sendIfWritableElseDrop(pubRecMessage);
    }

    void sendPubRec(int messageID, MqttReasonCodes.PubRec reasonCode) {
        LOG.trace("sendPubRec for messageID: {}, reason code: {}", messageID, reasonCode);
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBREC, false, AT_MOST_ONCE,
            false, 0);
        MqttPubReplyMessageVariableHeader variableHeader = new MqttPubReplyMessageVariableHeader(messageID,
            reasonCode.byteValue(), MqttProperties.NO_PROPERTIES);
        MqttPubAckMessage pubRecMessage = new MqttPubAckMessage(fixedHeader, variableHeader);

        sendIfWritableElseDrop(pubRecMessage);
    }

    private void processPubRel(MqttMessage msg) {
        final int messageID = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        final String clientID = bindedSession.getClientID();
        postOffice.routeCommand(clientID, "PUBREL", () -> {
            checkMatchSessionLoop(clientID);
            executePubRel(messageID);
            // increment send quota after send PUBCOMP to the client
            receivedQuota.releaseSlot();
            return null;
        });
    }

    private void executePubRel(int messageID) {
        bindedSession.receivedPubRelQos2(messageID);
        sendPubCompMessage(messageID);
    }

    void sendPublish(MqttPublishMessage publishMsg) {
        final int packetId = publishMsg.variableHeader().packetId();
        final String topicName = publishMsg.variableHeader().topicName();
        MqttQoS qos = publishMsg.fixedHeader().qosLevel();
        if (LOG.isTraceEnabled()) {
            LOG.trace("Sending PUBLISH({}) message. MessageId={}, topic={}, payload={} to {}", qos, packetId, topicName,
                DebugUtils.payload2Str(publishMsg.payload()), getClientId());
        } else {
            LOG.debug("Sending PUBLISH({}) message. MessageId={}, topic={} to {}", qos, packetId, topicName, getClientId());
        }
        sendIfWritableElseDrop(publishMsg);
    }

    void sendIfWritableElseDrop(MqttMessage msg) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("OUT {}", msg.fixedHeader().messageType());
        }
        if (channel.isWritable()) {
            LOG.debug("Sending message {} on the wire to {}", msg.fixedHeader().messageType(), getClientId());
            // Sending to external, retain a duplicate. Just retain is not
            // enough, since the receiver must have full control.
            // Retain because the OutboundHandler does a release of the buffer.
            Object retainedDup = msg;
            if (msg instanceof ByteBufHolder) {
                retainedDup = Utils.retainDuplicate((ByteBufHolder) msg, "mqtt connection send PUB");
            }

            ChannelFuture channelFuture;
            if (brokerConfig.getBufferFlushMillis() == BrokerConstants.IMMEDIATE_BUFFER_FLUSH) {
                channelFuture = channel.writeAndFlush(retainedDup);
            } else {
                channelFuture = channel.write(retainedDup);
            }
            channelFuture.addListener(FIRE_EXCEPTION_ON_FAILURE);
        } else {
            LOG.debug("Dropping message {} from the wire, msg: {}", msg.fixedHeader().messageType(), msg);
        }
    }

    public void writabilityChanged() {
        if (channel.isWritable()) {
            LOG.debug("Channel is again writable");
            postOffice.routeCommand(getClientId(), "writabilityChanged", () -> {
                bindedSession.writabilityChanged();
                return null;
            });
        }
    }

    void sendPubAck(int messageID) {
        LOG.trace("sendPubAck for messageID: {}", messageID);
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBACK, false, AT_MOST_ONCE,
                                                  false, 0);
        MqttPubAckMessage pubAckMessage = new MqttPubAckMessage(fixedHeader, from(messageID));
        sendIfWritableElseDrop(pubAckMessage);
    }

    void sendPubAck(int messageID, MqttReasonCodes.PubAck reasonCode) {
        LOG.trace("sendPubAck for messageID: {}, reason code: {}", messageID, reasonCode);
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBACK, false, AT_MOST_ONCE,
            false, 0);
        MqttPubReplyMessageVariableHeader variableHeader = new MqttPubReplyMessageVariableHeader(messageID,
            reasonCode.byteValue(), MqttProperties.NO_PROPERTIES);
        MqttPubAckMessage pubAckMessage = new MqttPubAckMessage(fixedHeader, variableHeader);

        sendIfWritableElseDrop(pubAckMessage);
    }

    private void sendPubCompMessage(int messageID) {
        LOG.trace("Sending PUBCOMP message messageId: {}", messageID);
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBCOMP, false, AT_MOST_ONCE, false, 0);
        MqttMessage pubCompMessage = new MqttMessage(fixedHeader, from(messageID));
        sendIfWritableElseDrop(pubCompMessage);
    }

    String getClientId() {
        return NettyUtils.clientID(channel);
    }

    String getUsername() {
        return NettyUtils.userName(channel);
    }

    static MqttPublishMessage createNotRetainedPublishMessage(String topic, MqttQoS qos, ByteBuf message,
                                                              int messageId, MqttProperties.MqttProperty... mqttProperties) {
        return createPublishMessage(topic, qos, message, messageId, false, false, mqttProperties);
    }

    static MqttPublishMessage createPublishMessage(String topic, MqttQoS qos, ByteBuf message,
                                                           int messageId, boolean retained, boolean isDup,
                                                           MqttProperties.MqttProperty... mqttProperties) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBLISH, isDup, qos, retained, 0);
        MqttProperties props = new MqttProperties();
        for (MqttProperties.MqttProperty mqttProperty : mqttProperties) {
            props.add(mqttProperty);
        }
        MqttPublishVariableHeader varHeader = new MqttPublishVariableHeader(topic, messageId, props);
        return new MqttPublishMessage(fixedHeader, varHeader, message);
    }

    static MqttPublishMessage createNotRetainedDuplicatedPublishMessage(int packetId, Topic topic, MqttQoS qos,
                                                                        ByteBuf payload,
                                                                        MqttProperties.MqttProperty... mqttProperties) {
        return createPublishMessage(topic.toString(), qos, payload, packetId, false, true, mqttProperties);
    }

    public void resendNotAckedPublishes() {
        bindedSession.resendInflightNotAcked();
    }

    int nextPacketId() {
        return lastPacketId.updateAndGet(v -> v == 65535 ? 1 : v + 1);
    }

    @Override
    public String toString() {
        return "MQTTConnection{channel=" + channel + ", connected=" + connected + '}';
    }

    InetSocketAddress remoteAddress() {
        return (InetSocketAddress) channel.remoteAddress();
    }

    public void readCompleted() {
        LOG.debug("readCompleted client CId: {}", getClientId());
        if (getClientId() != null) {
            // TODO drain all messages in target's session in-flight message queue
            queueDrainQueueCommand();
        }
    }

    private void queueDrainQueueCommand() {
        postOffice.routeCommand(getClientId(), "flushQueues", () -> {
            bindedSession.flushAllQueuedMessages();
            return null;
        });
    }

    public void flush() {
        channel.flush();
    }

    private boolean isBoundToSession() {
        return bindedSession != null && bindedSession.isBoundTo(this);
    }

    private boolean isSessionUnbound() {
        return bindedSession != null && bindedSession.isBoundTo(null);
    }

    public void bindSession(Session session) {
        bindedSession = session;
    }

    /**
     * Invoked internally by broker to disconnect a client and close the connection
     * */
    void brokerDisconnect() {
        final MqttMessage disconnectMsg = MqttMessageBuilders.disconnect().build();
        channel.writeAndFlush(disconnectMsg)
            .addListener(ChannelFutureListener.CLOSE);
    }

    void brokerDisconnect(MqttReasonCodes.Disconnect reasonCode) {
        this.connected = false;
        final MqttMessage disconnectMsg = MqttMessageBuilders.disconnect()
            .reasonCode(reasonCode.byteValue())
            .build();
        channel.writeAndFlush(disconnectMsg)
            .addListener(ChannelFutureListener.CLOSE);
    }

    void disconnectSession() {
        bindedSession.disconnect();
    }
}

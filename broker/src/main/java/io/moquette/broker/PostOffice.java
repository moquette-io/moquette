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

import io.moquette.broker.scheduler.Expirable;
import io.moquette.broker.scheduler.ScheduledExpirationService;
import io.moquette.broker.subscriptions.ISubscriptionsDirectory;
import io.moquette.broker.subscriptions.ShareName;
import io.moquette.broker.subscriptions.Subscription;
import io.moquette.broker.subscriptions.SubscriptionIdentifier;
import io.moquette.broker.subscriptions.Topic;
import io.moquette.interception.BrokerInterceptor;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubAckPayload;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static io.moquette.broker.Utils.messageId;
import io.moquette.interception.TopicRewriter;
import io.moquette.interception.TopicRewriterUnity;
import io.moquette.metrics.MetricsManager;
import io.moquette.metrics.MetricsProvider;
import static io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader.from;
import static io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE;
import static io.netty.handler.codec.mqtt.MqttQoS.EXACTLY_ONCE;
import static io.netty.handler.codec.mqtt.MqttQoS.FAILURE;

class PostOffice {

    private static final String INTERNAL_PUBLISHER = SourceIdentity.internal().getClientId();
    public static final String BT_ROUTE_TARGET = "Route to target session";
    public static final String BT_PUB_IN = "PUB in";

    /**
     * Maps the failed packetID per clientId (id client source, id_packet) -> [id client target]
     * */
    private static class FailedPublishCollection {

        static class PacketId {

            private final String clientId;
            private final int idPacket;

            PacketId(String clientId, int idPacket) {
                this.clientId = clientId;
                this.idPacket = idPacket;
            }
            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;
                PacketId packetId = (PacketId) o;
                return idPacket == packetId.idPacket && Objects.equals(clientId, packetId.clientId);
            }

            @Override
            public int hashCode() {
                return Objects.hash(clientId, idPacket);
            }

            public boolean belongToClient(String clientId) {
                return this.clientId.equals(clientId);
            }
        }

        private final ConcurrentMap<PacketId, Set<String>> packetsMap = new ConcurrentHashMap<>();

        private void insert(String clientId, int messageID, String failedClientId) {
            final PacketId packetId = new PacketId(clientId, messageID);
            packetsMap.computeIfAbsent(packetId, k -> new HashSet<>())
                .add(failedClientId);
        }

        public void remove(String clientId, int messageID, String targetClientId) {
            final PacketId packetId = new PacketId(clientId, messageID);
            packetsMap.computeIfPresent(packetId, (key, clientsSet) -> {
               clientsSet.remove(targetClientId);
               if (clientsSet.isEmpty()) {
                   // the mapping key, value is removed
                   return null;
               } else {
                   return clientsSet;
               }
            });
        }

        private void removeAll(int messageID, String clientId, Collection<String> routings) {
            for (String targetClientId : routings) {
                remove(clientId, messageID, targetClientId);
            }
        }

        void cleanupForClient(String clientId) {
            // the only way to linear scan the map to collect of PacketIds references,
            // for a following step of cleaning
            packetsMap.keySet().stream()
                .filter(packet -> packet.belongToClient(clientId))
                .forEach(packetsMap::remove);
        }

        void insertAll(int messageID, String clientId, Collection<String> routings) {
            for (String targetClientId : routings) {
                insert(clientId, messageID, targetClientId);
            }
        }

        Set<String> listFailed(String clientId, int messageID) {
            final PacketId packetId = new PacketId(clientId, messageID);
            return packetsMap.getOrDefault(packetId, Collections.emptySet());
        }
    }

    static class RouteResult {
        private final String clientId;
        private final Status status;
        private CompletableFuture queuedFuture;

        enum Status {SUCCESS, FAIL}

        public static RouteResult success(String clientId, CompletableFuture queuedFuture) {
            return new RouteResult(clientId, Status.SUCCESS, queuedFuture);
        }

        public static RouteResult failed(String clientId) {
            return failed(clientId, null);
        }

        public static RouteResult failed(String clientId, String error) {
           final CompletableFuture<Void> failed = new CompletableFuture<>();
            failed.completeExceptionally(new Error(error));
            return new RouteResult(clientId, Status.FAIL, failed);
        }

        private RouteResult(String clientId, Status status, CompletableFuture queuedFuture) {
            this.clientId = clientId;
            this.status = status;
            this.queuedFuture = queuedFuture;
        }

        public CompletableFuture completableFuture() {
            if (status == Status.FAIL) {
                throw new IllegalArgumentException("Accessing completable future on a failed result");
            }
            return queuedFuture;
        }

        public boolean isSuccess() {
            return status == Status.SUCCESS;
        }

        public RouteResult ifFailed(Runnable action) {
            if (!isSuccess()) {
                action.run();
            }
            return this;
        }
    }

    private static final Logger LOG = LoggerFactory.getLogger(PostOffice.class);

    private static final Set<String> NO_FILTER = new HashSet<>();

    private final Authorizator authorizator;
    private final ISubscriptionsDirectory subscriptions;
    private final IRetainedRepository retainedRepository;
    private final ISessionsRepository sessionRepository;
    private SessionRegistry sessionRegistry;
    private BrokerInterceptor interceptor;
    private TopicRewriter topicRewriter = new TopicRewriterUnity();
    private final FailedPublishCollection failedPublishes = new FailedPublishCollection();
    private final SessionEventLoopGroup sessionLoops;
    private final Clock clock;
    private final ScheduledExpirationService<ISessionsRepository.Will> willExpirationService;
    private final ScheduledExpirationService<ExpirableTopic> retainedMessagesExpirationService;
    private final MqttQoS maxServerGrantedQos;
    private final MetricsProvider metricsProvider;
    private final boolean checkRetainSource;


    static class ExpirableTopic implements Expirable {

        private final Topic topic;
        private Instant expireAt;

        public ExpirableTopic(Topic topic, Instant expireAt) {
            this.topic = topic;
            this.expireAt = expireAt;
        }

        @Override
        public Optional<Instant> expireAt() {
            return Optional.of(expireAt);
        }
    }

    /**
     * Used only in tests
     * */
    PostOffice(ISubscriptionsDirectory subscriptions, IRetainedRepository retainedRepository,
               SessionRegistry sessionRegistry, ISessionsRepository sessionRepository, BrokerInterceptor interceptor, Authorizator authorizator,
               SessionEventLoopGroup sessionLoops, MetricsProvider metricsProvider) {
        this(subscriptions, retainedRepository, sessionRegistry, sessionRepository, interceptor, authorizator, sessionLoops, Clock.systemDefaultZone(), metricsProvider);
    }

    PostOffice(ISubscriptionsDirectory subscriptions, IRetainedRepository retainedRepository,
               SessionRegistry sessionRegistry, ISessionsRepository sessionRepository, BrokerInterceptor interceptor,
               Authorizator authorizator,
               SessionEventLoopGroup sessionLoops, Clock clock, MetricsProvider metricsProvider) {
        this(subscriptions, retainedRepository, sessionRegistry, sessionRepository, interceptor, authorizator,
            sessionLoops, clock, EXACTLY_ONCE, metricsProvider);
    }

    PostOffice(ISubscriptionsDirectory subscriptions, IRetainedRepository retainedRepository,
               SessionRegistry sessionRegistry, ISessionsRepository sessionRepository, BrokerInterceptor interceptor,
               Authorizator authorizator,
               SessionEventLoopGroup sessionLoops, Clock clock, MqttQoS maxServerGrantedQos,
               MetricsProvider metricsProvider) {
        this(subscriptions, retainedRepository, sessionRegistry, sessionRepository, interceptor, authorizator,
            sessionLoops, clock, maxServerGrantedQos, metricsProvider, true);
    }

    PostOffice(ISubscriptionsDirectory subscriptions, IRetainedRepository retainedRepository,
               SessionRegistry sessionRegistry, ISessionsRepository sessionRepository, BrokerInterceptor interceptor,
               Authorizator authorizator,
               SessionEventLoopGroup sessionLoops, Clock clock, MqttQoS maxServerGrantedQos,
               MetricsProvider metricsProvider, boolean checkRetainSource) {
        this.checkRetainSource = checkRetainSource;
        this.authorizator = authorizator;
        this.subscriptions = subscriptions;
        this.retainedRepository = retainedRepository;
        this.sessionRepository = sessionRepository;
        this.sessionRegistry = sessionRegistry;
        this.interceptor = interceptor;
        this.sessionLoops = sessionLoops;
        this.clock = clock;
        this.maxServerGrantedQos = maxServerGrantedQos;
        this.metricsProvider = metricsProvider;

        this.willExpirationService = new ScheduledExpirationService<>(clock, this::publishWill);
        recreateWillExpires(sessionRepository);

        this.retainedMessagesExpirationService = new ScheduledExpirationService<>(clock, this::cleanRetainedExpired);
        recreateRetainedExpires(retainedRepository);
    }

    public void setTopicRewriter(TopicRewriter topicRewriter) {
        this.topicRewriter = topicRewriter;
    }

    private void cleanRetainedExpired(ExpirableTopic expirable) {
        retainedRepository.cleanRetained(expirable.topic);
    }

    private void recreateRetainedExpires(IRetainedRepository retainedRepository) {
        retainedRepository.listExpirable().forEach(this::trackRetainedForExpiry);
    }

    private void trackRetainedForExpiry(RetainedMessage m) {
        ExpirableTopic expirable = new ExpirableTopic(m.getTopic(), m.getExpiryTime());
        retainedMessagesExpirationService.track(m.getTopic().toString(), expirable);
    }

    private void recreateWillExpires(ISessionsRepository sessionRepository) {
        sessionRepository.listSessionsWill(willExpirationService::track);
    }

    public void fireWill(Session bindedSession) {
        final ISessionsRepository.Will will =  bindedSession.getWill();
        final String clientId = bindedSession.getClientID();

        if (will.delayInterval == 0) {
            // if interval is 0 fire immediately
            // MQTT3  3.1.2.8-17
            publishWill(will);
        } else {
            // MQTT5 MQTT-3.1.3-9
            final int executionInterval = Math.min(bindedSession.getSessionData().expiryInterval(), will.delayInterval);

            trackWillSpecificationForFutureFire(bindedSession, will, clientId, executionInterval);

            LOG.debug("Scheduled will message for client {} on topic {}", clientId, will.topic);
        }
    }

    private void trackWillSpecificationForFutureFire(Session bindedSession, ISessionsRepository.Will will, String clientId, int executionInterval) {
        // Update Session's SessionData with a new Will with computed expiration
        final ISessionsRepository.Will willWithEOL = will.withExpirationComputed(executionInterval, clock);
        // save the will in the will store
        sessionRepository.saveWill(bindedSession.getClientID(), willWithEOL);
        willExpirationService.track(clientId, willWithEOL);
    }

    private void publishWill(ISessionsRepository.Will will) {
        final Instant messageExpiryInstant = willMessageExpiry(will);
        MqttMessageBuilders.PublishBuilder publishBuilder = MqttMessageBuilders.publish()
            .topicName(will.topic)
            .retained(will.retained)
            .qos(will.qos)
            .payload(Unpooled.copiedBuffer(will.payload));

        MqttProperties willPublishProperties = copyWillProperties(will.properties);
        if (!willPublishProperties.listAll().isEmpty()) {
            publishBuilder.properties(willPublishProperties);
        }
        MqttPublishMessage willPublishMessage = publishBuilder.build();
        if (!authorizator.canWrite(Topic.asTopic(will.topic), will.userName, will.clientId)) {
            LOG.warn("client {} for user {} is not authorized to publish Last Will Testament on topic: {}", will.topic);
            return;
        }
        publish2Subscribers(will.clientId, messageExpiryInstant, willPublishMessage);
    }

    private static MqttProperties copyWillProperties(ISessionsRepository.WillOptions willOptions) {
        final MqttProperties willProperties = new MqttProperties();
        willOptions.payloadFormatIndicator().ifPresent(payloadFormatIndicator -> willProperties.add(
            new MqttProperties.IntegerProperty(MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), payloadFormatIndicator)));
        willOptions.contentType().ifPresent(contentType -> willProperties.add(
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), contentType)));
        willOptions.responseTopic().ifPresent(responseTopic -> willProperties.add(
            new MqttProperties.StringProperty(MqttPropertyType.RESPONSE_TOPIC.value(), responseTopic)));
        willOptions.correlationData().ifPresent(correlationData -> willProperties.add(
            new MqttProperties.BinaryProperty(MqttPropertyType.CORRELATION_DATA.value(), correlationData)));
        willOptions.userProperties().ifPresent(willUserProperties -> {
            if (!willUserProperties.isEmpty()) {
                MqttProperties.UserProperties userProperties = new MqttProperties.UserProperties();
                for (Map.Entry<String, String> userProperty : willUserProperties.entrySet()) {
                    userProperties.add(userProperty.getKey(), userProperty.getValue());
                }
                willProperties.add(userProperties);
            }
        });
        return willProperties;
    }

    private static Instant willMessageExpiry(ISessionsRepository.Will will) {
        Optional<Duration> messageExpiryOpt = will.properties.messageExpiry();
        if (messageExpiryOpt.isPresent()) {
            return Instant.now().plus(messageExpiryOpt.get());
        }
        return Instant.MAX;
    }

    /**
     * Wipe the eventual existing will delayed publish tasks.
     *
     * @param clientId session's Id.
     * */
    public void wipeExistingScheduledWill(String clientId) {
        if (willExpirationService.untrack(clientId)) {
            LOG.debug("Wiped task to delayed publish for old client {}", clientId);
        }

        sessionRepository.deleteWill(clientId);
    }

    public void subscribeClientToTopics(MqttSubscribeMessage msg, String clientID, String username,
                                        MQTTConnection mqttConnection) {
        // verify which topics of the subscribe ongoing has read access permission
        int messageID = messageId(msg);
        final Session session = sessionRegistry.retrieve(clientID);

        List<MqttTopicSubscription> ackingSubsriptions;
        if (mqttConnection.isProtocolVersion5()) {
            ackingSubsriptions = authorizator.verifyAlsoSharedTopicsReadAccess(clientID, username, msg);
        } else {
            ackingSubsriptions = authorizator.verifyTopicsReadAccess(clientID, username, msg);
        }
        ackingSubsriptions = updateWithMaximumSupportedQoS(ackingSubsriptions);
        MqttSubAckMessage ackMessage = doAckMessageFromValidateFilters(ackingSubsriptions, messageID);

        final Optional<SubscriptionIdentifier> subscriptionIdOpt;

        if (mqttConnection.isProtocolVersion5()) {
            try {
                subscriptionIdOpt = verifyAndExtractMessageIdentifier(msg);
            } catch (IllegalArgumentException ex) {
                session.disconnectFromBroker();
                return;
            }

            // Validate the shared-subscription format BEFORE parsing it. A filter such as "$share/grp"
            // (a share name with no "/{topicFilter}" part) would make extractShareName() evaluate
            // substring(7, -1) and throw StringIndexOutOfBoundsException while building the subscription.
            // MQTT-4.13.1-1 / MQTT-4.8.2: disconnect on a malformed shared subscription instead.
            Optional<MqttTopicSubscription> invalidSharedSubscription = ackingSubsriptions.stream()
                .filter(PostOffice::isNoFailure)
                .filter(SharedSubscriptionUtils::isSharedSubscription)
                .filter(s -> !SharedSubscriptionUtils.isValidSharedSubscription(s.topicFilter()))
                .findFirst();
            if (invalidSharedSubscription.isPresent()) {
                LOG.info("{} used a malformed shared subscription {}, disconnecting", clientID, invalidSharedSubscription.get().topicFilter());
                session.disconnectFromBroker();
                return;
            }

            List<Subscription> sharedSubscriptions = ackingSubsriptions.stream()
                .filter(PostOffice::isNoFailure)
                .filter(SharedSubscriptionUtils::isSharedSubscription)
                .map(s -> buildSharedSubscriptionFrom(s, clientID, subscriptionIdOpt))
                .collect(Collectors.toList());
            for (Subscription sub : sharedSubscriptions) {
                subscriptions.addShared(sub);
                session.addSubscription(sub);
                interceptor.notifyTopicSubscribed(sub, username);
            }
        } else {
            subscriptionIdOpt = Optional.empty();
        }

        // store topics of non-shared subscriptions in session
        List<Subscription> newSubscriptions = ackingSubsriptions.stream()
            .filter(sub -> sub.qualityOfService() != FAILURE)
            .filter(sub -> !SharedSubscriptionUtils.isSharedSubscription(sub.topicFilter()))
            .map(sub -> {
                final Topic topic = new Topic(sub.topicFilter());
                MqttSubscriptionOption option = sub.option();//MqttSubscriptionOption.onlyFromQos(sub.qualityOfService());
                final Subscription tempSub = new Subscription(clientID, topic, option, subscriptionIdOpt);
                return tempSub.withRewrittenTopic(topicRewriter.rewriteTopic(tempSub));
            }).collect(Collectors.toList());

        final Set<Subscription> subscriptionToSendRetained = newSubscriptions.stream()
            .map(this::addSubscriptionReportingNewStatus) // mutating operation of SubscriptionDirectory
            .filter(PostOffice::needToReceiveRetained)
            .map(couple -> couple.v2)
            .collect(Collectors.toSet());


        // add the subscriptions to Session
        session.addSubscriptions(newSubscriptions);

        // send ack message
        mqttConnection.sendSubAckMessage(messageID, ackMessage);

        // shared subscriptions doesn't receive retained messages
        publishRetainedMessagesForSubscriptions(clientID, subscriptionToSendRetained);

        for (Subscription subscription : newSubscriptions) {
            interceptor.notifyTopicSubscribed(subscription, username);
        }
    }

    private Subscription buildSharedSubscriptionFrom(MqttTopicSubscription s, String clientID, Optional<SubscriptionIdentifier> subscriptionIdOpt) {
        final Subscription tempSub = new Subscription(
            clientID,
            Topic.asTopic(SharedSubscriptionUtils.extractFilterFromShared(s.topicFilter())),
            s.option(),
            new ShareName(SharedSubscriptionUtils.extractShareName(s.topicFilter())), subscriptionIdOpt);
        return tempSub.withRewrittenTopic(topicRewriter.rewriteTopic(tempSub));
    }

    private static boolean needToReceiveRetained(Utils.Couple<Boolean, Subscription> addedAndSub) {
        MqttSubscriptionOption subOptions = addedAndSub.v2.getOption();
        switch (subOptions.retainHandling()) {
            case SEND_AT_SUBSCRIBE:
                return true;
            case SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS:
                if (addedAndSub.v1) {
                    return true;
                }
            default:
                return false;
        }
    }

    private Utils.Couple<Boolean, Subscription> addSubscriptionReportingNewStatus(Subscription subscription) {
        final boolean newlyAdded;
        newlyAdded = subscriptions.add(subscription);
        return new Utils.Couple<>(newlyAdded, subscription);
    }

    private List<MqttTopicSubscription> updateWithMaximumSupportedQoS(List<MqttTopicSubscription> subscriptions) {
        return subscriptions.stream()
            .map(this::updateWithMaximumSupportedQoS)
            .collect(Collectors.toList());
    }

    private MqttTopicSubscription updateWithMaximumSupportedQoS(MqttTopicSubscription s) {
        MqttQoS grantedQos = minQos(s.qualityOfService(), maxServerGrantedQos);
        MqttSubscriptionOption option = optionWithQos(grantedQos, s.option());
        return new MqttTopicSubscription(s.topicName(), option);
    }

    static MqttSubscriptionOption optionWithQos(MqttQoS grantedQos, MqttSubscriptionOption option) {
        return new MqttSubscriptionOption(grantedQos, option.isNoLocal(), option.isRetainAsPublished(), option.retainHandling());
    }

    private static MqttQoS minQos(MqttQoS q1, MqttQoS q2) {
        if (q1 == FAILURE || q2 == FAILURE) {
            return FAILURE;
        }
        return q1.value() < q2.value() ? q1 : q2;
    }

    private static Optional<SubscriptionIdentifier> verifyAndExtractMessageIdentifier(MqttSubscribeMessage msg) {
        final List<MqttProperties.MqttProperty<Integer>> subscriptionIdentifierProperties =
            (List<MqttProperties.MqttProperty<Integer>>) msg.idAndPropertiesVariableHeader().properties()
                .getProperties(MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value());
        if (subscriptionIdentifierProperties.size() > 1) {
            // more than 1 SUBSCRIPTION_IDENTIFIER property during subscribe is a protocol error
            LOG.warn("Received a Subscribe with more than one subscription identifier property ({})", subscriptionIdentifierProperties.size());
            throw new IllegalArgumentException("More than one subscription identifier properties");
        }
        if (subscriptionIdentifierProperties.isEmpty()) {
            return Optional.empty();
        }
        Integer value = subscriptionIdentifierProperties.iterator().next().value();
        try {
            return Optional.of(new SubscriptionIdentifier(value));
        } catch (IllegalArgumentException ex) {
            LOG.warn("Received a Subscribe with SubscriptionIdentifier value {} out of range 1..268435455", value);
            throw ex;
        }
    }

    private void publishRetainedMessagesForSubscriptions(String clientID, Collection<Subscription> newSubscriptions) {
        Session targetSession = this.sessionRegistry.retrieve(clientID);
        for (Subscription subscription : newSubscriptions) {
            final String topicFilter = subscription.getTopicFilterRewritten().toString();
            final Collection<RetainedMessage> retainedMsgs = retainedRepository.retainedOnTopic(topicFilter);

            if (retainedMsgs.isEmpty()) {
                LOG.debug("No retained messages matching topic filter {}", topicFilter);
                continue;
            }

            for (RetainedMessage retainedMsg : retainedMsgs) {
                if (checkRetainSource && !isRetainedSourceStillAuthorized(retainedMsg)) {
                    continue;
                }
                MqttProperties.MqttProperty[] properties = prepareSubscriptionProperties(subscription, Arrays.asList(retainedMsg.getMqttProperties()));
                final MqttQoS retainedQos = retainedMsg.qosLevel();
                MqttQoS qos = lowerQosToTheSubscriptionDesired(subscription, retainedQos);

                final ByteBuf payloadBuf = Unpooled.wrappedBuffer(retainedMsg.getPayload());
                properties = appendMessageExpiry(properties, retainedMsg);
                targetSession.sendRetainedPublishOnSessionAtQos(retainedMsg.getTopic(), qos, payloadBuf, properties);
                // We made the buffer, we must release it.
                payloadBuf.release();
            }
        }
    }

    /**
     * Re-apply the write authorization to the identity that published the retained message, so that a revoked
     * publisher can't keep delivering its retained message. A message without a recorded source (stored before
     * source tracking or with check_retain_source disabled) can't be verified, so it's not delivered.
     * */
    private boolean isRetainedSourceStillAuthorized(RetainedMessage retainedMsg) {
        final Optional<SourceIdentity> source = retainedMsg.getSource();
        if (!source.isPresent()) {
            LOG.warn("Retained message on topic {} has no source identity, can't verify write authorization, " +
                "not delivering it", retainedMsg.getTopic());
            return false;
        }
        final SourceIdentity identity = source.get();
        if (identity.isInternal()) {
            // published by the embedding application, which is not subject to authorization
            return true;
        }
        final boolean authorized = authorizator.canWrite(retainedMsg.getTopic(),
            identity.getUsername().orElse(null), identity.getClientId());
        if (!authorized) {
            LOG.info("Publisher of retained message on topic {} is no more authorized to write, not delivering it. " +
                "clientId: {}", retainedMsg.getTopic(), identity.getClientId());
        }
        return authorized;
    }

    private MqttProperties.MqttProperty[] appendMessageExpiry(MqttProperties.MqttProperty[] properties,
                                                              RetainedMessage retainedMsg) {
        if (retainedMsg.getExpiryTime() == null) {
            return properties;
        }

        // if expiration is present, compute the remaining expire seconds
        Duration remaining = Duration.between(retainedMsg.getExpiryTime(), Instant.now());
        int remainingSeconds = (int) remaining.toMillis() / 1000;
        MqttProperties.IntegerProperty expiryRemainProp = new MqttProperties.IntegerProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
            remainingSeconds);

        MqttProperties.MqttProperty[] newProperties = new MqttProperties.MqttProperty[properties.length + 1];
        System.arraycopy(properties, 0, newProperties, 0, properties.length);
        newProperties[properties.length] = expiryRemainProp;
        return newProperties;
    }

    /**
     * Create the SUBACK response from a list of topicFilters
     */
    private MqttSubAckMessage doAckMessageFromValidateFilters(List<MqttTopicSubscription> topicFilters, int messageId) {
        List<Integer> grantedQoSLevels = new ArrayList<>();
        for (MqttTopicSubscription req : topicFilters) {
            grantedQoSLevels.add(req.qualityOfService().value());
        }

        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.SUBACK, false, AT_MOST_ONCE,
            false, 0);
        MqttSubAckPayload payload = new MqttSubAckPayload(grantedQoSLevels);
        return new MqttSubAckMessage(fixedHeader, from(messageId), payload);
    }

    public void unsubscribe(List<String> topics, MQTTConnection mqttConnection, int messageId) {
        final String clientID = mqttConnection.getClientId();
        final Session session = sessionRegistry.retrieve(clientID);
        if (session == null) {
            // Session is already destroyed.
            // Just ack the client
            LOG.warn("Session not found when unsubscribing {}", clientID);
            mqttConnection.sendUnsubAckMessage(topics, clientID, messageId);
            return;
        }
        for (String t : topics) {
            Topic topic = new Topic(t);
            boolean validTopic = topic.isValid();
            if (!validTopic) {
                // close the connection, not valid topicFilter is a protocol violation
                mqttConnection.dropConnection();
                LOG.warn("Topic filter is not valid. topics: {}, offending topic filter: {}", topics, topic);
                return;
            }

            LOG.trace("Removing subscription topic={}", topic);
            Subscription subscription = session.getSubscription(topic);
            if (subscription == null) {
                LOG.debug("Client {} has no subscription on {}", clientID, t);
                continue;
            }
            if (subscription.hasShareName()) {
                subscriptions.removeSharedSubscription(subscription);
            } else {
                subscriptions.removeSubscription(subscription);
            }

            session.removeSubscription(topic);

            String username = NettyUtils.userName(mqttConnection.channel);
            interceptor.notifyTopicUnsubscribed(subscription, username);
        }

        // ack the client
        mqttConnection.sendUnsubAckMessage(topics, clientID, messageId);
    }

    CompletableFuture<Void> receivedPublishQos0(MQTTConnection connection, String username, String clientID, MqttPublishMessage msg,
                                                Instant messageExpiry) {
        final Topic topic = new Topic(msg.variableHeader().topicName());
        if (!authorizator.canWrite(topic, username, clientID)) {
            LOG.error("client is not authorized to publish on topic: {}", topic);
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, auth failed");
            return CompletableFuture.completedFuture(null);
        }

        if (isPayloadFormatToValidate(msg)) {
            if (!validatePayloadAsUTF8(msg)) {
                LOG.warn("Received not valid UTF-8 payload when payload format indicator was enabled (QoS0)");
                Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, invalid format");
                connection.brokerDisconnect(MqttReasonCodes.Disconnect.PAYLOAD_FORMAT_INVALID);
                connection.disconnectSession();
                connection.dropConnection();
                return CompletableFuture.completedFuture(null);
            }
        }

        final RoutingResults publishResult = publish2Subscribers(clientID, messageExpiry, msg);
        if (publishResult.isAllFailed()) {
            LOG.info("No one publish was successfully enqueued to session loops");
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, can't forward to next session loop");
            return CompletableFuture.completedFuture(null);
        }

        return publishResult.completableFuture().thenRun(() -> {
            if (msg.fixedHeader().isRetain()) {
                // QoS == 0 && retain => clean old retained
                retainedRepository.cleanRetained(topic);
            }

            interceptor.notifyTopicPublished(msg, clientID, username);
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok");
        });
    }

    RoutingResults receivedPublishQos1(MQTTConnection connection, String username, int messageID,
                                       MqttPublishMessage msg, Instant messageExpiry) {
        // verify if topic can be written
        final Topic topic = new Topic(msg.variableHeader().topicName());
        topic.getTokens();
        if (!topic.isValid()) {
            LOG.warn("Invalid topic format, force close the connection");
            connection.dropConnection();
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, qos1 invalid topic");
            return RoutingResults.preroutingError();
        }
        final String clientId = connection.getClientId();
        if (!authorizator.canWrite(topic, username, clientId)) {
            LOG.error("MQTT client: {} is not authorized to publish on topic: {}", clientId, topic);
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, qos1 auth failed");
            return RoutingResults.preroutingError();
        }

        if (isPayloadFormatToValidate(msg)) {
            if (!validatePayloadAsUTF8(msg)) {
                LOG.warn("Received not valid UTF-8 payload when payload format indicator was enabled (QoS1)");
                connection.sendPubAck(messageID, MqttReasonCodes.PubAck.PAYLOAD_FORMAT_INVALID);

                Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, qos1 invalid format");
                return RoutingResults.preroutingError();
            }
        }

        if (isContentTypeToValidate(msg)) {
            if (!validateContentTypeAsUTF8(msg)) {
                LOG.warn("Received not valid UTF-8 content type (QoS1)");
                Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, qos1 invalid content type");
                connection.brokerDisconnect(MqttReasonCodes.Disconnect.PROTOCOL_ERROR);
                connection.disconnectSession();
                connection.dropConnection();

                return RoutingResults.preroutingError();
            }
        }

        final RoutingResults routes;
        if (msg.fixedHeader().isDup()) {
            final Set<String> failedClients = failedPublishes.listFailed(clientId, messageID);
            routes = publish2Subscribers(clientId, failedClients, messageExpiry, msg);
        } else {
            routes = publish2Subscribers(clientId, messageExpiry, msg);
        }
        if (LOG.isTraceEnabled()) {
            LOG.trace("subscriber routes: {}", routes);
        }
        if (routes.isAllSuccess()) {
            // QoS1 message was enqueued successfully to every event loop
            connection.sendPubAck(messageID);
            manageRetain(topic, msg, clientId, username);
            interceptor.notifyTopicPublished(msg, clientId, username);
        } else {
            // some session event loop enqueue raised a problem
            failedPublishes.insertAll(messageID, clientId, routes.failedRoutings);
        }
        Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, qos1");

        // cleanup success resends from the failed publishes cache
        failedPublishes.removeAll(messageID, clientId, routes.successedRoutings);

        return routes;
    }

    private static boolean validatePayloadAsUTF8(MqttPublishMessage msg) {
        byte[] rawPayload = Utils.readBytesAndRewind(msg.payload());

        boolean isValid = true;
        try {
            // Decoder instance is stateful  so shouldn't be invoked concurrently, hence one instance per call.
            // Possible optimization is to use one instance per thread.
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(rawPayload));
        } catch (CharacterCodingException ex) {
            isValid = false;
        }
        return isValid;
    }

    private void manageRetain(Topic topic, MqttPublishMessage msg, String clientId, String username) {
        if (isRetained(msg)) {
            if (!msg.payload().isReadable()) {
                retainedRepository.cleanRetained(topic);
                // clean also the tracker
                retainedMessagesExpirationService.untrack(topic.toString());
            } else {
                // before wasn't stored
                MqttProperties publishProperties = msg.variableHeader().properties();
                if (hasProperty(publishProperties, MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL)) {
                    Duration messageExpiry = Duration.ofSeconds(getIntProperty(publishProperties,
                        MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL));
                    Instant expiryTime = Instant.now().plus(messageExpiry);
                    if (checkRetainSource) {
                        retainedRepository.retain(topic, msg, expiryTime, SourceIdentity.of(clientId, username));
                    } else {
                        retainedRepository.retainWithoutSourceIdentity(topic, msg, expiryTime);
                    }
                    // track the topic to be wiped
                    retainedMessagesExpirationService.track(topic.toString(), new ExpirableTopic(topic, expiryTime));
                } else {
                    if (checkRetainSource) {
                        retainedRepository.retain(topic, msg, SourceIdentity.of(clientId, username));
                    } else {
                        retainedRepository.retainWithoutSourceIdentity(topic, msg);
                    }
                }
            }
        }
    }

    private static boolean hasProperty(MqttProperties props, MqttPropertyType prop) {
        return props.getProperty(prop.value()) != null;
    }

    private static boolean isNoFailure(MqttTopicSubscription sub) {
        return sub.qualityOfService() != FAILURE;
    }

    private static int getIntProperty(MqttProperties props, MqttPropertyType prop) {
        MqttProperties.MqttProperty<Integer> mqttProperty = props.getProperty(prop.value());
        return mqttProperty.value();
    }

    private RoutingResults publish2Subscribers(String publisherClientId,
                                               Instant messageExpiry,
                                               MqttPublishMessage msg) {
        return publish2Subscribers(publisherClientId, NO_FILTER, messageExpiry, msg);
    }

    private class BatchingPublishesCollector {
        final List<Subscription>[] subscriptions;
        private final int eventLoops;
        private final SessionEventLoopGroup loopGroup;

        BatchingPublishesCollector(SessionEventLoopGroup loopGroup) {
            eventLoops = loopGroup.getEventLoopCount();
            this.loopGroup = loopGroup;
            subscriptions = new List[eventLoops];
        }

        public void add(Subscription sub) {
            final int targetQueueId = subscriberEventLoop(sub.getClientId());
            if (subscriptions[targetQueueId] == null) {
                subscriptions[targetQueueId] = new ArrayList<>();
            }
            subscriptions[targetQueueId].add(sub);
        }

        private int subscriberEventLoop(String clientId) {
            return loopGroup.targetQueueOrdinal(clientId);
        }

        List<RouteResult> routeBatchedPublishes(Consumer<List<Subscription>> action) {
            List<RouteResult> publishResults = new ArrayList<>(this.eventLoops);

            for (List<Subscription> subscriptionsBatch : subscriptions) {
                if (subscriptionsBatch == null) {
                    continue;
                }
                final String clientId = subscriptionsBatch.get(0).getClientId();
                if (LOG.isTraceEnabled()) {
                    final String subscriptionsDetails = subscriptionsBatch.stream()
                        .map(Subscription::toString)
                        .collect(Collectors.joining(",\n"));
                    final int loopId = subscriberEventLoop(clientId);
                    LOG.trace("Routing PUBLISH to eventLoop {}  for subscriptions [{}]", loopId, subscriptionsDetails);
                }
                publishResults.add(routeCommand(clientId, "batched PUB", () -> {
                    action.accept(subscriptionsBatch);
                    return null;
                }));
            }
            return publishResults;
        }

        Collection<String> subscriberIdsByEventLoop(String clientId) {
            final int targetQueueId = subscriberEventLoop(clientId);
            return subscriptions[targetQueueId].stream().map(Subscription::getClientId).collect(Collectors.toList());
        }

        public int countBatches() {
            int count = 0;
            for (List<Subscription> subscriptionsBatch : subscriptions) {
                if (subscriptionsBatch == null) {
                    continue;
                }
                count ++;
            }
            return count;
        }
    }

    private RoutingResults publish2Subscribers(String publisherClientId,
                                               Set<String> filterTargetClients, Instant messageExpiry,
                                               MqttPublishMessage msg) {
        metricsProvider.addPublish();
        final boolean retainPublish = msg.fixedHeader().isRetain();
        final Topic topic = new Topic(msg.variableHeader().topicName());
        final MqttQoS publishingQos = msg.fixedHeader().qosLevel();
        List<Subscription> topicMatchingSubscriptions = subscriptions.matchQosSharpening(topic);
        if (topicMatchingSubscriptions.isEmpty()) {
            // no matching subscriptions, clean exit
            LOG.trace("No matching subscriptions for topic: {}", topic);
            return new RoutingResults(Collections.emptyList(), Collections.emptyList(), CompletableFuture.completedFuture(null));
        }

        final BatchingPublishesCollector collector = new BatchingPublishesCollector(sessionLoops);

        //TODO this can be moved to use Streams API
        for (final Subscription sub : topicMatchingSubscriptions) {
            if (filterTargetClients == NO_FILTER || filterTargetClients.contains(sub.getClientId())) {
                if (sub.getOption().isNoLocal()) {
                    if (publisherClientId.equals(sub.getClientId())) {
                        // if noLocal do not publish to the publisher
                        continue;
                    }
                    collector.add(sub);
                } else {
                    collector.add(sub);
                }
            }
        }

        int subscriptionCount = collector.countBatches();
        if (subscriptionCount <= 0) {
            // no matching subscriptions, clean exit
            LOG.trace("No matching subscriptions for topic: {}", topic);
            return new RoutingResults(Collections.emptyList(), Collections.emptyList(), CompletableFuture.completedFuture(null));
        }
        
        // TODO this sanity check is an invariant and can be moved inside collector.countBatches() 
        // sanity check
        if (subscriptionCount > sessionLoops.getEventLoopCount()) {
            LOG.error("Cardinality of subscription batches ({}) is bigger then the available session loops {}",
                subscriptionCount, sessionLoops.getEventLoopCount());
            return new RoutingResults(Collections.emptyList(), Collections.emptyList(), CompletableFuture.completedFuture(null));
        }

        Utils.retain(msg, subscriptionCount, BT_ROUTE_TARGET);

        List<RouteResult> publishResults = collector.routeBatchedPublishes((batch) -> {
            publishToSession(topic, batch, publishingQos, retainPublish, messageExpiry, msg);
            Utils.release(msg, BT_ROUTE_TARGET);
        });

        final CompletableFuture[] publishFutures = publishResults.stream()
            .filter(RouteResult::isSuccess)
            .map(RouteResult::completableFuture).toArray(CompletableFuture[]::new);
        final CompletableFuture<Void> publishes = CompletableFuture.allOf(publishFutures);

        final List<String> failedRoutings = new ArrayList<>();
        final List<String> successedRoutings = new ArrayList<>();
        for (RouteResult rr : publishResults) {
            Collection<String> subscibersIds = collector.subscriberIdsByEventLoop(rr.clientId);
            if (rr.status == RouteResult.Status.FAIL) {
                failedRoutings.addAll(subscibersIds);
                Utils.release(msg, BT_ROUTE_TARGET + "- failed routing");
            } else {
                successedRoutings.addAll(subscibersIds);
            }
        }
        return new RoutingResults(successedRoutings, failedRoutings, publishes);
    }

    private void publishToSession(Topic topic, Collection<Subscription> subscriptions,
                                  MqttQoS publishingQos, boolean retainPublish, Instant messageExpiry, MqttPublishMessage msg) {
        ByteBuf duplicatedPayload = msg.payload().duplicate();
        for (Subscription sub : subscriptions) {
            MqttQoS qos = lowerQosToTheSubscriptionDesired(sub, publishingQos);
            boolean retained = false;
            if (sub.getOption().isRetainAsPublished()) {
                retained = retainPublish;
            }
            publishToSession(duplicatedPayload, topic, sub, qos, retained, messageExpiry, msg);
        }
    }

    private void publishToSession(ByteBuf payload, Topic topic, Subscription sub, MqttQoS qos, boolean retained,
                                  Instant messageExpiry, MqttPublishMessage msg) {
        Session targetSession = this.sessionRegistry.retrieve(sub.getClientId());

        boolean isSessionPresent = targetSession != null;
        if (isSessionPresent) {
            LOG.debug("Sending PUBLISH message to active subscriber CId: {}, topicFilter: {}, qos: {}",
                      sub.getClientId(), sub.getTopicFilterRewritten(), qos);

            if (sub.getTopicFilterClient().hasWildcard() && sub.isTopicRewritten()) {
                // Topic contains a wildcard AND is rewritten. The interceptor that did the rewriting
                // must tell us what topic name the client expects.
                topic = topicRewriter.rewriteTopicInverse(sub.getTopicFilterClient(), topic);
            }


            metricsProvider.addMessage(SessionEventLoop.getThreadQueueId(), qos.value());
            Collection<? extends MqttProperties.MqttProperty> existingProperties = msg.variableHeader().properties().listAll();
            final MqttProperties.MqttProperty[] properties = prepareSubscriptionProperties(sub, existingProperties);
            final SessionRegistry.PublishedMessage publishedMessage =
                new SessionRegistry.PublishedMessage(topic, qos, payload, retained, messageExpiry, properties);
            targetSession.sendPublishOnSessionAtQos(publishedMessage);
        } else {
            // If we are, the subscriber disconnected after the subscriptions tree selected that session as a
            // destination.
            LOG.debug("PUBLISH to not yet present session. CId: {}, topicFilter: {}, qos: {}", sub.getClientId(),
                      sub.getTopicFilterRewritten(), qos);
        }
    }

    private MqttProperties.MqttProperty[] prepareSubscriptionProperties(Subscription sub,
                                        Collection<? extends MqttProperties.MqttProperty> existingProperties) {

        // copy all properties except SubscriptionId
        Collection<MqttProperties.MqttProperty> properties = new ArrayList<>(existingProperties.size() + 1);
        for (MqttProperties.MqttProperty property : existingProperties) {
            // skip SUBSCRIPTION_IDENTIFIER because could be added by the subscription
            if (property.propertyId() != MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()) {
                properties.add(property);
            }
        }
        if (sub.hasSubscriptionIdentifier()) {
            MqttProperties.IntegerProperty subscriptionId = createSubscriptionIdProperty(sub);
            properties.add(subscriptionId);
        }

        return properties.toArray(new MqttProperties.MqttProperty[0]);
    }

    private MqttProperties.IntegerProperty createSubscriptionIdProperty(Subscription sub) {
        int subscriptionId = sub.getSubscriptionIdentifier().value();
        return new MqttProperties.IntegerProperty(MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), subscriptionId);
    }

    /**
     * First phase of a publish QoS2 protocol, sent by publisher to the broker. Publish to all interested
     * subscribers.
     * @return
     */
    RoutingResults receivedPublishQos2(MQTTConnection connection, MqttPublishMessage msg, String username,
                                       Instant messageExpiry) {
        LOG.trace("Processing PUB QoS2 message on connection: {}", connection);
        final Topic topic = new Topic(msg.variableHeader().topicName());

        final String clientId = connection.getClientId();
        if (!authorizator.canWrite(topic, username, clientId)) {
            LOG.error("MQTT client is not authorized to publish on topic: {}", topic);
            Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, phase 2 qos2 auth failed");
            // WARN this is a special case failed is empty, but this result is to be considered as error.
            return RoutingResults.preroutingError();
        }

        final int messageID = msg.variableHeader().packetId();
        if (isPayloadFormatToValidate(msg)) {
            if (!validatePayloadAsUTF8(msg)) {
                LOG.warn("Received not valid UTF-8 payload when payload format indicator was enabled (QoS2)");
                connection.sendPubRec(messageID, MqttReasonCodes.PubRec.PAYLOAD_FORMAT_INVALID);

                Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, phase 2 qos2 invalid format");
                return RoutingResults.preroutingError();
            }
        }

        final RoutingResults publishRoutings;
        if (msg.fixedHeader().isDup()) {
            final Set<String> failedClients = failedPublishes.listFailed(clientId, messageID);
            publishRoutings = publish2Subscribers(clientId, failedClients, messageExpiry, msg);
        } else {
            publishRoutings = publish2Subscribers(clientId, messageExpiry, msg);
        }
        if (publishRoutings.isAllSuccess()) {
            // QoS2 PUB message was enqueued successfully to every event loop
            connection.sendPubRec(messageID);
            manageRetain(topic, msg, clientId, username);
            interceptor.notifyTopicPublished(msg, clientId, username);
        } else {
            // some session event loop enqueue raised a problem
            failedPublishes.insertAll(messageID, clientId, publishRoutings.failedRoutings);
        }
        Utils.release(msg,PostOffice.BT_PUB_IN + " - ok, phase 2 qos2");

        // cleanup success resends from the failed publishes cache
        failedPublishes.removeAll(messageID, clientId, publishRoutings.successedRoutings);

        return publishRoutings;
    }

    static MqttQoS lowerQosToTheSubscriptionDesired(Subscription sub, MqttQoS qos) {
        if (qos.value() > sub.getOption().qos().value()) {
            qos = sub.getOption().qos();
        }
        return qos;
    }

    /**
     * Intended usage is only for embedded versions of the broker, where the hosting application
     * want to use the broker to send a publish message. Like normal external publish message but
     * with some changes to avoid security check, and the handshake phases for Qos1 and Qos2. It
     * also doesn't notifyTopicPublished because using internally the owner should already know
     * where it's publishing.
     *
     * @param msg      the message to publish
     * @return the result of the enqueuing operation to session loops.
     */
    public RoutingResults internalPublish(MqttPublishMessage msg) {
        final MqttQoS qos = msg.fixedHeader().qosLevel();
        final Topic topic = new Topic(msg.variableHeader().topicName());
        final ByteBuf payload = msg.payload();
        LOG.info("Sending internal PUBLISH message Topic={}, qos={}", topic, qos);

        final RoutingResults publishResult = publish2Subscribers(INTERNAL_PUBLISHER, Instant.MAX, msg);
        LOG.trace("after routed publishes: {}", publishResult);

        if (!isRetained(msg)) {
            return publishResult;
        }
        if (qos == AT_MOST_ONCE || payload.readableBytes() == 0) {
            // QoS == 0 && retain => clean old retained
            retainedRepository.cleanRetained(topic);
            return publishResult;
        }
        if (checkRetainSource) {
            retainedRepository.retain(topic, msg, SourceIdentity.internal());
        } else {
            retainedRepository.retainWithoutSourceIdentity(topic, msg);
        }
        return publishResult;
    }

    private static boolean isRetained(MqttPublishMessage msg) {
        return msg.fixedHeader().isRetain();
    }

    private static boolean isPayloadFormatToValidate(MqttPublishMessage msg) {
        MqttProperties.MqttProperty payloadFormatProperty = msg.variableHeader().properties()
            .getProperty(MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value());
        if (payloadFormatProperty == null) {
            return false;
        }

        if (payloadFormatProperty instanceof MqttProperties.IntegerProperty) {
            return ((MqttProperties.IntegerProperty) payloadFormatProperty).value() == 1;
        }
        return false;
    }

    private static boolean isContentTypeToValidate(MqttPublishMessage msg) {
        MqttProperties.MqttProperty contentTypeProperty = msg.variableHeader().properties()
            .getProperty(MqttPropertyType.CONTENT_TYPE.value());
        return contentTypeProperty != null;
    }

    private static boolean validateContentTypeAsUTF8(MqttPublishMessage msg) {
        MqttProperties.StringProperty contentTypeProperty = (MqttProperties.StringProperty) msg.variableHeader().properties()
            .getProperty(MqttPropertyType.CONTENT_TYPE.value());

        byte[] rawPayload = contentTypeProperty.value().getBytes();

        boolean isValid = true;
        try {
            // Decoder instance is stateful  so shouldn't be invoked concurrently, hence one instance per call.
            // Possible optimization is to use one instance per thread.
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(rawPayload));
        } catch (CharacterCodingException ex) {
            isValid = false;
        }
        return isValid;
    }

    /**
     * notify MqttConnectMessage after connection established (already pass login).
     * @param msg
     */
    void dispatchConnection(MqttConnectMessage msg, InetSocketAddress remoteAddress) {
        interceptor.notifyClientConnected(msg, remoteAddress);
    }

    void dispatchDisconnection(String clientId,String userName) {
        interceptor.notifyClientDisconnected(clientId, userName);
    }

    void dispatchConnectionLost(String clientId,String userName) {
        interceptor.notifyClientConnectionLost(clientId, userName);
    }

    String sessionLoopThreadName(String clientId) {
        return sessionLoops.sessionLoopThreadName(clientId);
    }

    /**
     * Route the command to the owning SessionEventLoop
     * */
    public RouteResult routeCommand(String clientId, String actionDescription, Callable<Void> action) {
        return sessionLoops.routeCommand(clientId, actionDescription, action);
    }

    public void terminate() {
        willExpirationService.shutdown();
        retainedMessagesExpirationService.shutdown();
        sessionLoops.terminate();
    }

    /**
     * Clean up all the data related to the specified client;
     * */
    public void clientDisconnected(String clientID, String userName) {
        dispatchDisconnection(clientID, userName);
        this.failedPublishes.cleanupForClient(clientID);
    }
}

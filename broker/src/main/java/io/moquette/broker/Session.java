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

import static io.moquette.BrokerConstants.FLIGHT_BEFORE_RESEND_MS;

import io.moquette.broker.SessionRegistry.EnqueuedMessage;
import io.moquette.broker.SessionRegistry.PublishedMessage;
import io.moquette.broker.subscriptions.Subscription;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

class Session {

    private static final Logger LOG = LoggerFactory.getLogger(Session.class);
    // By specification session expiry value of 0xEFFFFFFF (UINT_MAX) (seconds) means
    // session that doesn't expire, it's ~68 years.
    static final int INFINITE_EXPIRY = Integer.MAX_VALUE;
    private final boolean resendInflightOnTimeout;
    private Collection<Integer> nonAckPacketIds;
    
    private AtomicLong inFlightSeqNumber = new AtomicLong();

    static class InFlightPacket implements Delayed {

        final int packetId;
        private long startTime;
        private final long seqNumber; 

        InFlightPacket(int packetId, long delayInMilliseconds, long sequenceNumber) {
            LOG.info("InFlightPacket created");
            this.packetId = packetId;
            this.startTime = System.currentTimeMillis() + delayInMilliseconds;
            this.seqNumber = sequenceNumber;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            long diff = startTime - System.currentTimeMillis();
            return unit.convert(diff, TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed o) {
            if ((this.startTime - ((InFlightPacket) o).startTime) == 0) {
                return Long.compare(this.seqNumber, ((InFlightPacket) o).seqNumber);
            }
            if ((this.startTime - ((InFlightPacket) o).startTime) > 0) {
                return 1;
            } else {
                return -1;
            }
        }
    }

    enum SessionStatus {
        CONNECTED, CONNECTING, DISCONNECTING, DISCONNECTED, DESTROYED
    }

    private boolean clean;
    private final SessionMessageQueue<SessionRegistry.EnqueuedMessage> sessionQueue;
    private final Authorizator authorizator;
    private final AtomicReference<SessionStatus> status = new AtomicReference<>(SessionStatus.DISCONNECTED);
    private MQTTConnection mqttConnection;
    private final Map<String, Subscription> subscriptions = new HashMap<>();
    // Insertion order is important, to resent the packetIds in the order they were received
    private final Map<Integer, SessionRegistry.EnqueuedMessage> inflightWindow = new LinkedHashMap<>();
    // used only in MQTT3 where resends are done on timeout of ACKs.
    private final DelayQueue<InFlightPacket> inflightTimeouts = new DelayQueue<>();
    private final Map<Integer, MqttPublishMessage> qos2Receiving = new HashMap<>();
    private ISessionsRepository.SessionData data;
    private boolean resendingNonAcked = false;
    // packet ids in flight that hold a slot of the bound connection's send quota. A message sent on an earlier
    // connection holds none on this one, so its resend takes one; a resend on the connection that sent it doesn't.
    private final Set<Integer> sendSlotHolders = new HashSet<>();

    Session(ISessionsRepository.SessionData data, boolean clean, SessionMessageQueue<SessionRegistry.EnqueuedMessage> sessionQueue,
            Authorizator authorizator) {
        if (sessionQueue == null) {
            throw new IllegalArgumentException("sessionQueue parameter can't be null");
        }
        if (authorizator == null) {
            throw new IllegalArgumentException("authorizator parameter can't be null");
        }
        this.authorizator = authorizator;
        this.data = data;
        this.clean = clean;
        this.sessionQueue = sessionQueue;
        // in MQTT3 cleanSession = true means  expiryInterval=0 else infinite
//        expiryInterval = clean ? 0 : 0xFFFFFFFF;
        this.resendInflightOnTimeout = data.protocolVersion() != MqttVersion.MQTT_5;
    }

    public boolean expireImmediately() {
        return data.expiryInterval() == 0;
    }

    public void updateSessionData(ISessionsRepository.SessionData newSessionData) {
        this.data = newSessionData;
    }

    void markAsNotClean() {
        this.clean = false;
    }

    void markConnecting() {
        assignState(SessionStatus.DISCONNECTED, SessionStatus.CONNECTING);
    }

    boolean completeConnection() {
        return assignState(Session.SessionStatus.CONNECTING, Session.SessionStatus.CONNECTED);
    }

    void bind(MQTTConnection mqttConnection) {
        if (this.mqttConnection != mqttConnection) {
            // a new connection comes with a send quota of its own, none of its slots is taken yet
            sendSlotHolders.clear();
        }
        this.mqttConnection = mqttConnection;
    }

    private void takeSendSlot(int packetId) {
        if (sendSlotHolders.add(packetId)) {
            mqttConnection.sendQuota().consumeSlot();
        }
    }

    private void releaseSendSlot(int packetId) {
        if (sendSlotHolders.remove(packetId)) {
            mqttConnection.sendQuota().releaseSlot();
        }
    }

    private int slotsNeededToResend(Collection<Integer> packetIds) {
        int needed = 0;
        for (Integer packetId : packetIds) {
            if (!sendSlotHolders.contains(packetId)) {
                needed++;
            }
        }
        return needed;
    }

    boolean isBoundTo(MQTTConnection mqttConnection) {
        return this.mqttConnection == mqttConnection;
    }

    public boolean disconnected() {
        return status.get() == SessionStatus.DISCONNECTED;
    }

    public boolean connected() {
        return status.get() == SessionStatus.CONNECTED;
    }

    public String getClientID() {
        return data.clientId();
    }

    public List<Subscription> getSubscriptions() {
        return new ArrayList<>(subscriptions.values());
    }

    public void addSubscription(Subscription sub) {
        String topic = sub.getOriginalTopicFilterWithSharename();
        subscriptions.put(topic, sub);
    }

    public void addSubscriptions(List<Subscription> newSubscriptions) {
        for (Subscription sub : newSubscriptions) {
            addSubscription(sub);
        }
    }

    public Subscription getSubscription(Topic topic) {
        return subscriptions.get(topic.toString());
    }

    public void removeSubscription(Topic topic) {
        subscriptions.remove(topic.toString());
    }

    public boolean hasWill() {
        return getSessionData().hasWill();
    }

    public ISessionsRepository.Will getWill() {
        return getSessionData().will();
    }

    boolean assignState(SessionStatus expected, SessionStatus newState) {
        return status.compareAndSet(expected, newState);
    }

    public void closeImmediately() {
        mqttConnection.dropConnection();
        mqttConnection = null;
        status.set(SessionStatus.DISCONNECTED);
    }

    public void disconnect() {
        final boolean res = assignState(SessionStatus.CONNECTED, SessionStatus.DISCONNECTING);
        if (!res) {
            // someone already moved away from CONNECTED
            // TODO what to do?
            return;
        }

        mqttConnection = null;
        updateSessionData(data.withoutWill());

        assignState(SessionStatus.DISCONNECTING, SessionStatus.DISCONNECTED);
    }

    boolean isClean() {
        return clean;
    }

    public void processPubRec(int pubRecPacketId) {
        // Message discarded, make sure any buffers in it are released
        cleanFromInflight(pubRecPacketId);
        SessionRegistry.EnqueuedMessage removed = inflightWindow.remove(pubRecPacketId);
        if (removed == null) {
            LOG.warn("Received a PUBREC with not matching packetId");
            return;
        }
        Utils.release(removed, "target session - phase 1 Qos2 pull from inflight");
        if (removed instanceof SessionRegistry.PubRelMarker) {
            // a duplicate PUBREC, as to a PUBLISH resent before the first PUBREC arrived: the flow stays in its
            // second step, holding its send slot until PUBCOMP, and the PUBREL is sent again
            LOG.info("Received a PUBREC for packetId that was already moved in second step of Qos2");
        }

        if (mqttConnection == null) {
            return;
        }
        inflightWindow.put(pubRecPacketId, new SessionRegistry.PubRelMarker());
        if (resendInflightOnTimeout) {
            inflightTimeouts.add(new InFlightPacket(pubRecPacketId, FLIGHT_BEFORE_RESEND_MS, inFlightSeqNumber.getAndIncrement()));
        }
        MqttMessage pubRel = MQTTConnection.pubrel(pubRecPacketId);
        mqttConnection.sendIfWritableElseDrop(pubRel);

        if (resendingNonAcked) {
            resendInflightNotAcked();
        } else {
            drainQueueToConnection();
        }
    }

    public void processPubComp(int messageID) {
        // Message discarded, make sure any buffers in it are released
        cleanFromInflight(messageID);
        SessionRegistry.EnqueuedMessage removed = inflightWindow.remove(messageID);
        if (removed == null) {
            LOG.warn("Received a PUBCOMP with not matching packetId in the inflight cache");
            return;
        }
        Utils.release(removed, "target session - phase 2 Qos2 pull from inflight");
        if (mqttConnection == null) {
            LOG.info("Received PUBCOMP {} for session {} with no active connection", messageID, getClientID());
            return;
        }
        releaseSendSlot(messageID);
        if (resendingNonAcked) {
            resendInflightNotAcked();
        } else {
            drainQueueToConnection();
        }

        // TODO notify the interceptor
//                final InterceptAcknowledgedMessage interceptAckMsg = new InterceptAcknowledgedMessage(inflightMsg,
// topic, username, messageID);
//                m_interceptor.notifyMessageAcknowledged(interceptAckMsg);
    }

    public void sendRetainedPublishOnSessionAtQos(Topic topic, MqttQoS qos, ByteBuf payload,
                                                  MqttProperties.MqttProperty... mqttProperties) {
        final PublishedMessage publishedMessage = new PublishedMessage(topic, qos, payload, true, Instant.MAX, mqttProperties);
        sendPublishOnSessionAtQos(publishedMessage);
    }

    void sendPublishOnSessionAtQos(PublishedMessage publishRequest) {
        switch (publishRequest.getPublishingQos()) {
            case AT_MOST_ONCE:
                if (connected()) {
                    sendPublishQos0(publishRequest);
                }
                break;
            case AT_LEAST_ONCE:
                sendPublishQos1(publishRequest);
                break;
            case EXACTLY_ONCE:
                sendPublishQos2(publishRequest);
                break;
            case FAILURE:
                LOG.error("Not admissible");
        }
    }

    private void sendPublishQos0(PublishedMessage publishRequest) {
        if (publishRequest.isExpired()) {
            LOG.debug("Sending publish at QoS0 already expired, drop it");
            return;
        }

        MqttProperties.MqttProperty[] mqttProperties = publishRequest.updatePublicationExpiryIfPresentOrAdd();
        if (mqttConnection.exceedsClientMaximumPacketSize(publishRequest.getTopic().toString(),
                publishRequest.getPublishingQos(), publishRequest.getPayload(), mqttProperties)) {
            // MQTT-3.1.2-25 discarded without sending it, as if it had completed sending it
            return;
        }
        MqttPublishMessage publishMsg = MQTTConnection.createPublishMessage(publishRequest.getTopic().toString(),
            publishRequest.getPublishingQos(), publishRequest.getPayload(), 0,
            publishRequest.retained, false, mqttProperties);
        mqttConnection.sendPublish(publishMsg);
    }

    private void sendPublishQos1(PublishedMessage publishRequest) {
        if (!connected() && isClean()) {
            //pushing messages to disconnected not clean session
            return;
        }
        if (publishRequest.isExpired()) {
            LOG.debug("Sending publish at QoS1 already expired, expected to happen before {}, drop it", publishRequest.messageExpiry);
            return;
        }

        final MQTTConnection localMqttConnectionRef = mqttConnection;
        sendPublishInFlightWindowOrQueueing(localMqttConnectionRef, publishRequest);
    }

    private void sendPublishQos2(PublishedMessage publishRequest) {
        if (publishRequest.isExpired()) {
            LOG.debug("Sending publish at QoS2 already expired, drop it");
            return;
        }
        final MQTTConnection localMqttConnectionRef = mqttConnection;
        sendPublishInFlightWindowOrQueueing(localMqttConnectionRef, publishRequest);
    }

    private void sendPublishInFlightWindowOrQueueing(MQTTConnection localMqttConnectionRef,
                                                     PublishedMessage publishRequest) {
        // retain the payload because it's going to be added to map or to the queue.
        Utils.retain(publishRequest, "target session - forward to inflight or queue");

        if (canSkipQueue(localMqttConnectionRef)) {
            MqttProperties.MqttProperty[] mqttProperties = publishRequest.updatePublicationExpiryIfPresentOrAdd();
            if (localMqttConnectionRef.exceedsClientMaximumPacketSize(publishRequest.topic.toString(),
                    publishRequest.getPublishingQos(), publishRequest.payload, mqttProperties)) {
                // MQTT-3.1.2-25 discarded without sending it, as if it had completed sending it
                Utils.release(publishRequest, "target session - exceeds client maximum packet size");
                return;
            }
            int packetId = localMqttConnectionRef.nextPacketId();
            takeSendSlot(packetId);

            LOG.debug("Adding into inflight for session {} at QoS {}", getClientID(), publishRequest.getPublishingQos());

            EnqueuedMessage old = inflightWindow.put(packetId, publishRequest);
            // If there already was something, release it. Its send slot, if it held one, is the new message's now.
            if (old != null) {
                Utils.release(old, "target session - replace existing slot");
            }
            if (resendInflightOnTimeout) {
                LOG.info("Adding into inflight resend");
                inflightTimeouts.add(new InFlightPacket(packetId, FLIGHT_BEFORE_RESEND_MS, inFlightSeqNumber.getAndIncrement()));
            }

            MqttPublishMessage publishMsg = MQTTConnection.createPublishMessage(
                publishRequest.topic.toString(), publishRequest.getPublishingQos(),
                publishRequest.payload, packetId, publishRequest.retained, false, mqttProperties);
            localMqttConnectionRef.sendPublish(publishMsg);

            drainQueueToConnection();
        } else {
            try {
                sessionQueue.enqueue(publishRequest);
                LOG.debug("Enqueue to peer session {} at QoS {}", getClientID(), publishRequest.getPublishingQos());
            } catch (IllegalStateException e) {
                LOG.info("Message was dropped: " + e.getMessage());
            }
        }
    }

    private boolean canSkipQueue(MQTTConnection localMqttConnectionRef) {
        return localMqttConnectionRef != null &&
            sessionQueue.isEmpty() &&
            mqttConnection.sendQuota().hasFreeSlots() &&
            connected() &&
            localMqttConnectionRef.channel.isWritable();
    }

    private boolean inflightHasSlotsAndConnectionIsUp() {
        return mqttConnection.sendQuota().hasFreeSlots() &&
            connected() &&
            mqttConnection.channel.isWritable();
    }

    void pubAckReceived(int ackPacketId) {
        // TODO remain to invoke in somehow m_interceptor.notifyMessageAcknowledged
        cleanFromInflight(ackPacketId);
        SessionRegistry.EnqueuedMessage removed = inflightWindow.remove(ackPacketId);
        if (removed == null) {
            LOG.warn("Received a PUBACK with not matching packetId({}) in the inflight cache({})",
                ackPacketId, inflightWindow.keySet());
            return;
        }
        Utils.release(removed, "target session - inflight remove");

        if (mqttConnection == null) {
            // the client already disconnected, nothing to release on the send quota or to send
            LOG.info("Received PUBACK {} for session {} with no active connection", ackPacketId, getClientID());
            return;
        }
        releaseSendSlot(ackPacketId);
        LOG.debug("Received PUBACK {} for session {}", ackPacketId, getClientID());
        if (resendingNonAcked) {
            resendInflightNotAcked();
        } else {
            drainQueueToConnection();
        }
    }

    private void cleanFromInflight(int ackPacketId) {
        inflightTimeouts.removeIf(d -> d.packetId == ackPacketId);
    }

    public void flushAllQueuedMessages() {
        drainQueueToConnection();
    }

    public void resendInflightNotAcked() {
        if (!resendingNonAcked) {
            if (resendInflightOnTimeout) {
                // MQTT3 behavior, resend on timeout
                Collection<InFlightPacket> expired = new ArrayList<>();
                inflightTimeouts.drainTo(expired);
                nonAckPacketIds = expired.stream().map(p -> p.packetId).collect(Collectors.toList());
            } else {
                // MQTT5 behavior resend only not acked present in reopened session.
                // need a copy else removing from the nonAckPacketIds would remove also from inflightWindow
                nonAckPacketIds = new ArrayList<>(inflightWindow.keySet());
            }

            debugLogPacketIds(nonAckPacketIds);
        }

        // a message resent on the connection that sent it still holds its send slot, only the others take one
        while (slotsNeededToResend(nonAckPacketIds) > mqttConnection.sendQuota().availableSlots()) {
            // Send quota is smaller than the inflight messages to resend, split it.
            // Next partition will be sent on PUBACK, PUBREC or PUBCOMP reception to continue flushing the in flight.
            resendingNonAcked = true;
            int freeSlots = mqttConnection.sendQuota().availableSlots();
            if (freeSlots <= 0) {
                // no slot to resend into: the next PUBACK or PUBCOMP continues
                return;
            }
            List<Integer> partition = new ArrayList<>();
            for (Integer packetId : nonAckPacketIds) {
                if (!sendSlotHolders.contains(packetId)) {
                    if (freeSlots == 0) {
                        break;
                    }
                    freeSlots--;
                }
                partition.add(packetId);
            }

            final int sent = resendNonAckedIdsPartition(partition);

            // clean up the partition sent
            for (Integer id : partition) {
                nonAckPacketIds.remove(id);
            }
            if (sent > 0) {
                return;
            }
            // nothing of the partition was sent, all its messages were dropped: no acknowledge will come to
            // continue with the next partition, so go on with it now.
        }
        final boolean wasResending = resendingNonAcked;
        final int sent = resendNonAckedIdsPartition(nonAckPacketIds);
        resendingNonAcked = false;
        if (sent == 0 && wasResending) {
            // same for the last partition: no acknowledge will come to drain the queue
            drainQueueToConnection();
        }
    }

    /**
     * @return the number of packets sent, the ones dropped are not counted.
     */
    private int resendNonAckedIdsPartition(Collection<Integer> packetIdsToResend) {
        int sent = 0;
        for (Integer notAckPacketId : packetIdsToResend) {
            final EnqueuedMessage msg = inflightWindow.get(notAckPacketId);
            if (msg == null) {
                // Already acked...
                continue;
            }
            if (msg instanceof SessionRegistry.PubRelMarker) {
                MqttMessage pubRel = MQTTConnection.pubrel(notAckPacketId);
                if (resendInflightOnTimeout) {
                    LOG.info("Adding into inflight resend");
                    inflightTimeouts.add(new InFlightPacket(notAckPacketId, FLIGHT_BEFORE_RESEND_MS, inFlightSeqNumber.getAndIncrement()));
                }
                // the QoS2 flow holds its slot until PUBCOMP, which releases it
                takeSendSlot(notAckPacketId);
                mqttConnection.sendIfWritableElseDrop(pubRel);
                sent++;
            } else {
                final PublishedMessage pubMsg = (PublishedMessage) msg;
                final Topic topic = pubMsg.topic;
                if (currentPrincipalCannotRead(topic)) {
                    // session taken over by a principal that can't read the topic, drop instead of resending
                    inflightWindow.remove(notAckPacketId);
                    releaseSendSlot(notAckPacketId);
                    Utils.release(pubMsg, "target session - resend inflight drop unauthorized");
                    continue;
                }
                final MqttQoS qos = pubMsg.publishingQos;
                final ByteBuf payload = pubMsg.payload;
                final MqttProperties.MqttProperty<?>[] mqttProperties = pubMsg.mqttProperties;
                if (mqttConnection.exceedsClientMaximumPacketSize(topic.toString(), qos, payload, mqttProperties)) {
                    // a reconnected client could announce a smaller maximum: MQTT-3.1.2-25 discarded without
                    // sending it, as if it had completed sending it
                    inflightWindow.remove(notAckPacketId);
                    releaseSendSlot(notAckPacketId);
                    Utils.release(pubMsg, "target session - resend inflight exceeds client maximum packet size");
                    continue;
                }
                // message fetched from map, but not removed from map. No need to duplicate or release.
                MqttPublishMessage publishMsg = MQTTConnection.createNotRetainedDuplicatedPublishMessage(
                    notAckPacketId, topic, qos, payload, mqttProperties);
                if (resendInflightOnTimeout) {
                    LOG.info("Adding into inflight resend");
                    inflightTimeouts.add(new InFlightPacket(notAckPacketId, FLIGHT_BEFORE_RESEND_MS, inFlightSeqNumber.getAndIncrement()));
                }
                takeSendSlot(notAckPacketId);
                mqttConnection.sendPublish(publishMsg);
                sent++;
            }
        }
        return sent;
    }

    private void debugLogPacketIds(Collection<Integer> packetIds) {
        if (!LOG.isDebugEnabled() || packetIds.isEmpty()) {
            return;
        }

        StringBuilder sb = new StringBuilder();
        for (Integer packetId : packetIds) {
            sb.append(packetId).append(", ");
        }
        LOG.debug("Resending {} in flight packets [{}]", packetIds.size(), sb);
    }

    /**
     * Verify that the principal of the currently bound connection (null username for anonymous) is allowed
     * to read the topic of a message published before the (re)connection.
     */
    private boolean currentPrincipalCannotRead(Topic topic) {
        final boolean nonReadable = !authorizator.canRead(topic, mqttConnection.getUsername(), getClientID());
        if (nonReadable) {
            LOG.warn("Dropping message on topic {} for client {}, the connected principal has no read permission",
                topic, getClientID());
        }
        return nonReadable;
    }

    private void drainQueueToConnection() {
        // consume the queue
        while (connected() && !sessionQueue.isEmpty() && inflightHasSlotsAndConnectionIsUp()) {
            final SessionRegistry.EnqueuedMessage msg = sessionQueue.dequeue();
            if (msg == null) {
                // Our message was already fetched by another Thread.
                return;
            }
            final SessionRegistry.PublishedMessage msgPub = (SessionRegistry.PublishedMessage) msg;
            if (msgPub.isExpired()) {
                LOG.debug("Drop an expired message contained in the queue");
                return;
            }

            if (currentPrincipalCannotRead(msgPub.topic)) {
                // the session could have been taken over by a principal different from the one that
                // queued this message, don't leak content it's not entitled to read.
                Utils.release(msg, "target session - drain queue drop unauthorized");
                continue;
            }

            MqttProperties.MqttProperty[] mqttProperties = msgPub.updatePublicationExpiryIfPresentOrAdd();
            if (mqttConnection.exceedsClientMaximumPacketSize(msgPub.topic.toString(), msgPub.publishingQos,
                    msgPub.payload, mqttProperties)) {
                // MQTT-3.1.2-25 discarded without sending it, as if it had completed sending it
                Utils.release(msg, "target session - drain queue exceeds client maximum packet size");
                continue;
            }

            int sendPacketId = mqttConnection.nextPacketId();
            takeSendSlot(sendPacketId);

            // Putting it in a map, but the retain is cancelled out by the below release.
            EnqueuedMessage old = inflightWindow.put(sendPacketId, msg);
            // Its send slot, if it held one, is the new message's now.
            if (old != null) {
                Utils.release(old, "target session - drain queue push to inflight");
            }
            if (resendInflightOnTimeout) {
                LOG.info("Adding into inflight drain");
                inflightTimeouts.add(new InFlightPacket(sendPacketId, FLIGHT_BEFORE_RESEND_MS, inFlightSeqNumber.getAndIncrement()));
            }

            MqttPublishMessage publishMsg = MQTTConnection.createNotRetainedPublishMessage(
                msgPub.topic.toString(),
                msgPub.publishingQos,
                msgPub.payload,
                sendPacketId,
                mqttProperties);
            mqttConnection.sendPublish(publishMsg);

            // we fetched msg from a map, but the release is cancelled out by the above retain
        }
    }

    public void writabilityChanged() {
        drainQueueToConnection();
    }

    public void reconnectSession() {
        LOG.trace("Republishing all saved messages for session {}", this);
        if (resendingNonAcked) {
            // a resend split by the send quota of an earlier connection starts over: the new connection has a
            // quota of its own
            resendingNonAcked = false;
            if (resendInflightOnTimeout) {
                // the ids that resend didn't reach yet had their resend timeouts drained when it started: due now
                for (Integer packetId : nonAckPacketIds) {
                    inflightTimeouts.add(new InFlightPacket(packetId, 0, inFlightSeqNumber.getAndIncrement()));
                }
            }
        }
        resendInflightNotAcked();

        if (!resendingNonAcked) {
            // if resend of inflight is bigger than send quota, till it's finished
            // do not drain the queue.
            // send queued messages while offline
            drainQueueToConnection();
        }
    }

    public void receivedPublishQos2(int messageID, MqttPublishMessage msg) {
        // Retain before putting msg in map.
        Utils.retain(msg, "phase 2 qos2");

        MqttPublishMessage old = qos2Receiving.put(messageID, msg);
        // In case of evil client with duplicate msgid.
        Utils.release(old, "phase 2 qos2 - packet id duplicated");

//        mqttConnection.sendPublishReceived(messageID);
    }

    public void receivedPubRelQos2(int messageID) {
        // Done with the message, remove from queue and release payload.
        final MqttPublishMessage removedMsg = qos2Receiving.remove(messageID);
        Utils.release(removedMsg, "phase 2 qos2");
    }

    Optional<InetSocketAddress> remoteAddress() {
        if (connected()) {
            return Optional.of(mqttConnection.remoteAddress());
        }
        return Optional.empty();
    }

    public void cleanUp() {
        // in case of in memory session queues all contained messages
        // has to be released.
        sessionQueue.closeAndPurge();
        inflightTimeouts.clear();
        for (EnqueuedMessage msg : inflightWindow.values()) {
            Utils.release(msg, "session cleanup - inflight window");
        }
        for (MqttPublishMessage msg : qos2Receiving.values()) {
            Utils.release(msg, "session cleanup - phase 2 cache");
        }
    }

    ISessionsRepository.SessionData getSessionData() {
        return this.data;
    }

    /**
     * Disconnect the client from the broker, sending a disconnect and closing the connection
     * */
    public void disconnectFromBroker() {
        mqttConnection.brokerDisconnect(MqttReasonCodes.Disconnect.MALFORMED_PACKET);
        disconnect();
    }

    @Override
    public String toString() {
        return "Session{" +
            "clientId='" + data.clientId() + '\'' +
            ", clean=" + clean +
            ", status=" + status +
            ", inflightSlots=" + mqttConnection.sendQuota().availableSlots() +
            '}';
    }
}

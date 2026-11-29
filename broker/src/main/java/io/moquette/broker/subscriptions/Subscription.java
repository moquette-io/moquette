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
package io.moquette.broker.subscriptions;

import static io.moquette.broker.subscriptions.ShareName.EMPTY_SHARENAME;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Maintain the information about which Topic a certain ClientID is subscribed and at which QoS
 */
public final class Subscription implements Serializable, Comparable<Subscription> {

    private static final long serialVersionUID = -3383457629635732794L;
    private final MqttSubscriptionOption option;
    final String clientId;
    final Topic topicFilterClient;
    private final Topic topicFilterRewritten;
    final ShareName shareName;

    private final Optional<SubscriptionIdentifier> subscriptionId;
    // set on the copy selected to deliver for overlapping subscriptions; not part of the identity, not persisted
    private final transient List<SubscriptionIdentifier> overlappingSubscriptionIds;

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options) {
        this(clientId, topicFilter, options, EMPTY_SHARENAME, Optional.empty());
    }

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options, SubscriptionIdentifier subscriptionId) {
        this(clientId, topicFilter, options, EMPTY_SHARENAME, Optional.ofNullable(subscriptionId));
    }

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options, ShareName shareName) {
        this(clientId, topicFilter, options, shareName, Optional.empty());
    }

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options, ShareName shareName,
            SubscriptionIdentifier subscriptionId) {
        this(clientId, topicFilter, options, shareName, Optional.ofNullable(subscriptionId));
    }

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options,
            Optional<SubscriptionIdentifier> subscriptionId) {
        this(clientId, topicFilter, options, EMPTY_SHARENAME, subscriptionId);
    }

    public Subscription(String clientId, Topic topicFilter, MqttSubscriptionOption options, ShareName shareName,
            Optional<SubscriptionIdentifier> subscriptionId) {
        this(clientId, topicFilter, topicFilter, options, shareName, subscriptionId);
    }

    public Subscription(String clientId, Topic topicFilterClient, Topic topicFilterRewritten, MqttSubscriptionOption options,
            ShareName shareName, Optional<SubscriptionIdentifier> subscriptionId) {
        this(clientId, topicFilterClient, topicFilterRewritten, options, shareName, subscriptionId,
            Collections.emptyList());
    }

    private Subscription(String clientId, Topic topicFilterClient, Topic topicFilterRewritten,
            MqttSubscriptionOption options, ShareName shareName, Optional<SubscriptionIdentifier> subscriptionId,
            List<SubscriptionIdentifier> overlappingSubscriptionIds) {
        this.clientId = clientId;
        this.topicFilterClient = topicFilterClient;
        this.topicFilterRewritten = topicFilterRewritten;
        this.shareName = shareName;
        this.subscriptionId = subscriptionId;
        this.option = options;
        this.overlappingSubscriptionIds = overlappingSubscriptionIds;
    }

    public String getClientId() {
        return clientId;
    }

    public Topic getTopicFilterRewritten() {
        return topicFilterRewritten;
    }

    public Topic getTopicFilterClient() {
        return topicFilterClient;
    }

    /**
     * Returns the original topic string the client sent, including the
     * $share/sharename/ part for shared subscriptions.
     *
     * @return the original topic string.
     */
    public String getOriginalTopicFilterWithSharename() {
        if (shareName.isEmpty()) {
            return topicFilterClient.toString();
        }
        return "$share/" + shareName.getShareName() + "/" + topicFilterClient.toString();
    }

    /**
     * Check if the client topic was rewritten to a different internal topic.
     *
     * @return true if the client topic is different from the internal topic.
     */
    public boolean isTopicRewritten() {
        return topicFilterRewritten.equals(topicFilterClient);
    }

    public boolean qosLessThan(Subscription sub) {
        return option.qos().value() < sub.option.qos().value();
    }

    public boolean hasSubscriptionIdentifier() {
        return subscriptionId.isPresent();
    }

    public SubscriptionIdentifier getSubscriptionIdentifier() {
        return subscriptionId.get();
    }

    /**
     * The subscription identifiers a message delivered through this subscription has to carry: the ones of all
     * the overlapping subscriptions when this was selected to deliver a single copy for them, else its own, if any.
     */
    public Collection<SubscriptionIdentifier> getSubscriptionIdentifiers() {
        if (overlappingSubscriptionIds != null && !overlappingSubscriptionIds.isEmpty()) {
            return overlappingSubscriptionIds;
        }
        return subscriptionId.map(Collections::singletonList).orElse(Collections.emptyList());
    }

    /**
     * @return true when the given identifiers are exactly this subscription's own, so there is nothing to add.
     */
    boolean hasOnlySubscriptionIdentifiers(Collection<SubscriptionIdentifier> identifiers) {
        if (!subscriptionId.isPresent()) {
            return identifiers.isEmpty();
        }
        return identifiers.size() == 1 && identifiers.contains(subscriptionId.get());
    }

    /**
     * @param overlappingSubscriptionIds the identifiers of all the client's subscriptions matching the topic,
     *                                   which the single copy of the message carries [MQTT-3.3.4-4].
     * @return a copy of this subscription that carries them.
     */
    Subscription withOverlappingSubscriptionIdentifiers(
            List<SubscriptionIdentifier> overlappingSubscriptionIds) {
        return new Subscription(clientId, topicFilterClient, topicFilterRewritten, option, shareName, subscriptionId,
            Collections.unmodifiableList(overlappingSubscriptionIds));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Subscription that = (Subscription) o;
        return Objects.equals(clientId, that.clientId)
            && Objects.equals(shareName, that.shareName)
            && Objects.equals(topicFilterRewritten, that.topicFilterRewritten);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, shareName, topicFilterRewritten);
    }

    @Override
    public String toString() {
        return String.format("[filter:%s, clientID: %s, options: %s - shareName: %s]", topicFilterRewritten, clientId, option, shareName);
    }

    @Override
    public Subscription clone() {
        try {
            return (Subscription) super.clone();
        } catch (CloneNotSupportedException e) {
            return null;
        }
    }

    // The identity is important because used in CTries CNodes to check when a subscription is a duplicate or not.
    @Override
    public int compareTo(Subscription o) {
        int compare = this.clientId.compareTo(o.clientId);
        if (compare != 0) {
            return compare;
        }
        compare = this.shareName.compareTo(o.shareName);
        if (compare != 0) {
            return compare;
        }
        return this.topicFilterRewritten.compareTo(o.topicFilterRewritten);
    }

    public String clientAndShareName() {
        return clientId + (shareName.isEmpty() ? "" : "-" + shareName);
    }

    public boolean hasShareName() {
        return !shareName.isEmpty();
    }

    public ShareName getShareName() {
        return shareName;
    }

    public MqttSubscriptionOption getOption() {
        return option;
    }

    public Subscription withRewrittenTopic(Topic topicFilterRewritten) {
        if (this.topicFilterRewritten.equals(topicFilterRewritten)) {
            // No actual rewrite happened.
            return this;
        }
        return new Subscription(clientId, topicFilterClient, topicFilterRewritten, option, shareName, subscriptionId);
    }
}

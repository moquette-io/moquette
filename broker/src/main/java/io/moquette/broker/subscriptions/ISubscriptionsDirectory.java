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

import io.moquette.broker.ISubscriptionsRepository;

import java.util.ArrayList;
import java.util.List;

/**
 * Contains all topic filters that are used to  match against topic names.
 * */
public interface ISubscriptionsDirectory {

    void init(ISubscriptionsRepository sessionsRepository);

    List<Subscription> matchWithoutQosSharpening(Topic topic);

    List<Subscription> matchQosSharpening(Topic topic);

    /**
     * As {@link #matchQosSharpening(Topic)}, leaving out the publisher's own No Local subscriptions
     * [MQTT-3.8.3-3]. This default keeps the old behaviour of filtering after the selection of one subscription
     * per client; implementations should override it to filter before.
     *
     * @param topic the topic name the message is published on.
     * @param publisherClientId the client id of the publisher.
     * @return the subscriptions the message is delivered to, one for each client, shared ones apart.
     */
    default List<Subscription> matchQosSharpening(Topic topic, String publisherClientId) {
        final List<Subscription> matching = new ArrayList<>();
        for (Subscription subscription : matchQosSharpening(topic)) {
            if (!(subscription.getOption().isNoLocal() && publisherClientId.equals(subscription.getClientId()))) {
                matching.add(subscription);
            }
        }
        return matching;
    }

    boolean add(Subscription subscription);

    void addShared(Subscription subscription);

    void removeSubscription(Subscription subscription);

    /**
     * Removes shared subscription.
     *
     * @param subscription The subscription to remove.
     * */
    void removeSharedSubscription(Subscription subscription);

    int size();

    String dumpTree();

    /**
     * Removes all the shared subscriptions for the given session.
     *
     * @param clientId The session identifier.
     * */
    void removeSharedSubscriptionsForClient(String clientId);
}

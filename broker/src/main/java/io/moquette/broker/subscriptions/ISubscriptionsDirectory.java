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

import java.util.List;
import java.util.Set;

/**
 * Contains all topic filters that are used to  match against topic names.
 * */
public interface ISubscriptionsDirectory {

    void init(ISubscriptionsRepository sessionsRepository);

    List<Subscription> matchWithoutQosSharpening(Topic topic);

    List<Subscription> matchQosSharpening(Topic topic);

    default boolean add(Subscription subscription) {
        return add(subscription, true);
    }

    boolean add(Subscription sub, boolean persistent);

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

    /**
     * @param clientId The session identifier.
     * @return all the subscriptions (shared and not) held for the given client.
     * */
    List<Subscription> clientSubscriptions(String clientId);

    /**
     * Removes, from the directory and from the storage, all the subscriptions (shared and not) owned by
     * clients that are not in the given set. Used at startup to drop the subscriptions that outlived their session.
     *
     * @param clientIdsToKeep The identifiers of the clients whose subscriptions must be kept.
     * @return the number of removed subscriptions.
     * */
    int removeSubscriptionsOfClientsNotIn(Set<String> clientIdsToKeep);
}

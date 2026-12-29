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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class CTrieSubscriptionDirectory implements ISubscriptionsDirectory {

    private static final Logger LOG = LoggerFactory.getLogger(CTrieSubscriptionDirectory.class);

    private CTrie ctrie;
    private volatile ISubscriptionsRepository subscriptionsRepository;

    private final ConcurrentMap<String, List<Subscription>> clientSharedSubscriptions = new ConcurrentHashMap<>();

    @Override
    public void init(ISubscriptionsRepository subscriptionsRepository) {
        LOG.info("Initializing CTrie");
        ctrie = new CTrie();

        LOG.info("Initializing subscriptions store...");
        this.subscriptionsRepository = subscriptionsRepository;
        // reload any subscriptions persisted
        if (LOG.isTraceEnabled()) {
            LOG.trace("Reloading all stored subscriptions. SubscriptionTree = {}", dumpTree());
        }

        for (Subscription subscription : this.subscriptionsRepository.listAllSubscriptions()) {
            LOG.debug("Re-subscribing {}", subscription);
            try {
                ctrie.addToTree(subscription);
            } catch (IllegalStateException e) {
                LOG.warn("Failed to add subscription", e);
            }
        }

        for (Subscription shared : subscriptionsRepository.listAllSharedSubscription()) {
            LOG.debug("Re-subscribing shared {}", shared);
            try {
                ctrie.addToTree(shared);
            } catch (IllegalStateException e) {
                LOG.warn("Failed to add subscription", e);
            }
        }

        if (LOG.isTraceEnabled()) {
            LOG.trace("Stored subscriptions have been reloaded. SubscriptionTree = {}", dumpTree());
        }
    }

    @Override
    public List<Subscription> clientSubscriptions(String clientId) {
        return subscriptionsRepository.listSubscriptionsForClient(clientId);
    }

    /**
     * Given a topic string return the clients subscriptions that matches it. Topic string can't
     * contain character # and + because they are reserved to listeners subscriptions, and not topic
     * publishing.
     *
     * @param topicName
     *            to use for search matching subscriptions.
     * @return the list of matching subscriptions, or empty if not matching.
     */
    @Override
    public List<Subscription> matchWithoutQosSharpening(Topic topicName) {
        return ctrie.recursiveMatch(topicName);
    }

    @Override
    public List<Subscription> matchQosSharpening(Topic topicName) {
        final List<Subscription> subscriptions = matchWithoutQosSharpening(topicName);

        // for each session select the subscription with higher QoS
        return selectSubscriptionsWithHigherQoSForEachSession(subscriptions);
    }

    private static List<Subscription> selectSubscriptionsWithHigherQoSForEachSession(List<Subscription> subscriptions) {
        // for each session select the subscription with higher QoS
        Map<String, Subscription> subsGroupedByClient = new HashMap<>();
        for (Subscription sub : subscriptions) {
            // If same client is subscribed to two different shared subscription that overlaps
            // then it has to return both subscriptions, because the share name made them independent.
            final String key = sub.clientAndShareName();
            Subscription existingSub = subsGroupedByClient.get(key);
            // update the selected subscriptions if not present or if it has a greater qos
            if (existingSub == null || existingSub.qosLessThan(sub)) {
                subsGroupedByClient.put(key, sub);
            }
        }
        return new ArrayList<>(subsGroupedByClient.values());
    }

    @Override
    public boolean add(Subscription sub, boolean persistent) {
        requireNonShared(sub, "Adding a shared subscription using the non-shared method.");
        boolean notExistingSubscription;
        try {
            notExistingSubscription = ctrie.addToTree(sub);
        } catch (IllegalStateException e) {
            LOG.warn("Failed to add subscription", e);
            return false;
        }
        if (persistent) {
            subscriptionsRepository.addNewSubscription(sub);
        }
        return notExistingSubscription;
    }

    @Override
    public void addShared(Subscription sub) {
        requireShared(sub, "Adding a non-shared subscription using the shared method.");
        ctrie.addToTree(sub);
        subscriptionsRepository.addNewSharedSubscription(sub);
        List<Subscription> sharedSubscriptions = clientSharedSubscriptions.computeIfAbsent(sub.getClientId(), unused -> new ArrayList<>());
        sharedSubscriptions.add(sub);
    }

    /**
     * Removes subscription from CTrie, adds TNode when the last client unsubscribes, then calls for cleanTomb in a
     * separate atomic CAS operation.
     *
     * @param sub the subscription to remove.
     */
    @Override
    public void removeSubscription(Subscription sub) {
        requireNonShared(sub, "Removing a shared subscription using the non-shared method.");
        ctrie.removeFromTree(sub);
        subscriptionsRepository.removeSubscription(sub);
    }

    @Override
    public void removeSharedSubscription(Subscription subscription) {
        requireShared(subscription, "Removing a non-shared subscription using the shared method.");
        ctrie.removeFromTree(subscription);

        subscriptionsRepository.removeSharedSubscription(subscription);

        final String clientId = subscription.getClientId();
        List<Subscription> sharedSubscriptions = clientSharedSubscriptions.get(clientId);
        if (sharedSubscriptions != null && !sharedSubscriptions.isEmpty()) {
            sharedSubscriptions.remove(subscription);
        }
    }

    @Override
    public int removeSubscriptionsOfClientsNotIn(Set<String> clientIdsToKeep) {
        // copy before removing, the repository could return a view of its storage
        final List<Subscription> orphans = new ArrayList<>();
        for (Subscription sub : subscriptionsRepository.listAllSubscriptions()) {
            if (!clientIdsToKeep.contains(sub.getClientId())) {
                orphans.add(sub);
            }
        }
        final List<Subscription> sharedOrphans = new ArrayList<>();
        for (Subscription sub : subscriptionsRepository.listAllSharedSubscription()) {
            if (!clientIdsToKeep.contains(sub.getClientId())) {
                sharedOrphans.add(sub);
            }
        }

        orphans.forEach(this::removeSubscription);
        sharedOrphans.forEach(this::removeSharedSubscription);
        return orphans.size() + sharedOrphans.size();
    }

    @Override
    public int size() {
        return ctrie.size();
    }

    @Override
    public String dumpTree() {
        return ctrie.dumpTree();
    }

    @Override
    public void removeSharedSubscriptionsForClient(String clientId) {
        List<Subscription> sessionSharedSubscriptions = clientSharedSubscriptions.remove(clientId);
        if (sessionSharedSubscriptions != null) {
            // remove the client from all shared subscriptions
            for (Subscription subscription : sessionSharedSubscriptions) {
                ctrie.removeFromTree(subscription);
            }
        }

        subscriptionsRepository.removeAllSharedSubscriptions(clientId);
    }

    private static void requireShared(Subscription sub, String errorMessage) {
        if (!sub.hasShareName()) {
            throw new IllegalArgumentException(errorMessage);
        }
    }

    private static void requireNonShared(Subscription sub, String errorMessage) {
        if (sub.hasShareName()) {
            throw new IllegalArgumentException(errorMessage);
        }
    }
}

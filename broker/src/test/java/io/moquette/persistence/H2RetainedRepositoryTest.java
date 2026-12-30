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

package io.moquette.persistence;

import io.moquette.broker.RetainedMessage;
import io.moquette.broker.SourceIdentity;
import io.moquette.broker.subscriptions.Topic;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.h2.mvstore.MVStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class H2RetainedRepositoryTest {

    @TempDir
    Path tempFolder;

    private String storePath;
    private MVStore mvStore;
    private H2RetainedRepository repository;

    @BeforeEach
    public void setUp() {
        storePath = tempFolder.resolve("retained.mv").toString();
        openStore();
    }

    private void openStore() {
        mvStore = new MVStore.Builder().fileName(storePath).open();
        repository = new H2RetainedRepository(mvStore);
    }

    @AfterEach
    public void tearDown() {
        mvStore.close();
    }

    private static MqttPublishMessage publishOf(String topic) {
        return MqttMessageBuilders.publish()
            .qos(MqttQoS.AT_LEAST_ONCE)
            .topicName(topic)
            .retained(true)
            .payload(Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8))
            .build();
    }

    private RetainedMessage reloadSingle(String topic) {
        mvStore.commit();
        mvStore.close();
        openStore();
        Collection<RetainedMessage> retained = repository.retainedOnTopic(topic);
        assertEquals(1, retained.size());
        return retained.iterator().next();
    }

    @Test
    public void publisherIsStoredAndLoadedAfterReopen() {
        repository.retain(new Topic("a/b"), publishOf("a/b"), SourceIdentity.of("alice-client", "alice"));

        RetainedMessage loaded = reloadSingle("a/b");

        assertEquals(SourceIdentity.of("alice-client", "alice"), loaded.getSource().get());
        assertEquals("payload", new String(loaded.getPayload(), StandardCharsets.UTF_8));
    }

    @Test
    public void publisherIsStoredAndLoadedForMessageWithExpiry() {
        Instant expiry = Instant.now().plusSeconds(3600);
        repository.retain(new Topic("a/b"), publishOf("a/b"), expiry, SourceIdentity.of("alice-client", "alice"));

        RetainedMessage loaded = reloadSingle("a/b");

        assertEquals(SourceIdentity.of("alice-client", "alice"), loaded.getSource().get());
        assertNotNull(loaded.getExpiryTime());
        assertEquals(expiry.toEpochMilli(), loaded.getExpiryTime().toEpochMilli());
    }

    @Test
    public void anonymousPublisherHasNullUsername() {
        repository.retain(new Topic("a/b"), publishOf("a/b"), SourceIdentity.unauthenticated("anon-client"));

        RetainedMessage loaded = reloadSingle("a/b");

        assertEquals("anon-client", loaded.getSource().get().getClientId());
        assertFalse(loaded.getSource().get().getUsername().isPresent());
    }

    @Test
    public void emptyUsernameIsKeptDistinctFromNoUsername() {
        repository.retain(new Topic("a/b"), publishOf("a/b"), SourceIdentity.of("empty-user-client", ""));

        RetainedMessage loaded = reloadSingle("a/b");

        assertEquals(SourceIdentity.of("empty-user-client", ""), loaded.getSource().get());
        assertEquals("", loaded.getSource().get().getUsername().get());
        assertNotEquals(SourceIdentity.unauthenticated("empty-user-client"), loaded.getSource().get());
    }

    @Test
    public void internalPublisherIsStoredAndLoaded() {
        repository.retain(new Topic("a/b"), publishOf("a/b"), SourceIdentity.internal());

        RetainedMessage loaded = reloadSingle("a/b");

        assertEquals(SourceIdentity.internal(), loaded.getSource().get());
        assertTrue(loaded.getSource().get().isInternal());
    }

    @Test
    public void messageStoredWithoutSourceIsLoadedWithoutSource() {
        repository.retainWithoutSourceIdentity(new Topic("a/b"), publishOf("a/b"));

        RetainedMessage loaded = reloadSingle("a/b");

        assertFalse(loaded.getSource().isPresent());
        assertEquals("payload", new String(loaded.getPayload(), StandardCharsets.UTF_8));
    }
}

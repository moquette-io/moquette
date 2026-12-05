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

import java.util.Objects;
import java.util.Optional;

/**
 * Identity of the client that originated a message: its clientId and, if the client was authenticated, its username.
 * */
public final class SourceIdentity {

    private final String clientId;
    private final String username;
    private final boolean internal;

    private SourceIdentity(String clientId, String username, boolean internal) {
        this.clientId = Objects.requireNonNull(clientId, "clientId can't be null");
        this.username = username;
        this.internal = internal;
    }

    /**
     * @param username the username of the client, null if the client is not authenticated. An empty string is
     *                 a valid username (MQTT doesn't forbid it) and it's distinct from no username.
     * */
    public static SourceIdentity of(String clientId, String username) {
        return new SourceIdentity(clientId, username, false);
    }

    public static SourceIdentity unauthenticated(String clientId) {
        return new SourceIdentity(clientId, null, false);
    }

    /**
     * Identity of the broker itself, used for messages published by the embedding application through
     * the internal publish. It's not a client, so it's never subject to authorization checks and
     * it can't be forged by a client choosing a particular clientId.
     * */
    public static SourceIdentity internal() {
        return new SourceIdentity("internal_publisher", null, true);
    }

    public boolean isInternal() {
        return internal;
    }

    public String getClientId() {
        return clientId;
    }

    /**
     * @return the username, empty if the client is unauthenticated.
     * */
    public Optional<String> getUsername() {
        return Optional.ofNullable(username);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SourceIdentity)) {
            return false;
        }
        SourceIdentity that = (SourceIdentity) o;
        return internal == that.internal && clientId.equals(that.clientId) && Objects.equals(username, that.username);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, username, internal);
    }

    @Override
    public String toString() {
        return "SourceIdentity{clientId='" + clientId + "', username=" + (username == null ? "<none>" : "'" + username + "'")
            + (internal ? ", internal" : "") + '}';
    }
}

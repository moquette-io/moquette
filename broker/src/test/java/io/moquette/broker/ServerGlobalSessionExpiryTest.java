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

import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static io.moquette.broker.Session.INFINITE_EXPIRY;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class ServerGlobalSessionExpiryTest {

    @Test
    public void givenNoPersistentClientExpirationThenSessionsNeverExpire() {
        assertEquals(INFINITE_EXPIRY, Server.globalSessionExpirySeconds(configWithExpiration(null)));
    }

    @Test
    public void givenPersistentClientExpirationShorterThanTwentyFourDaysThenItIsReadInSeconds() {
        assertEquals(24 * 60 * 60, Server.globalSessionExpirySeconds(configWithExpiration("1d")));
    }

    @Test
    public void givenPersistentClientExpirationLongerThanTwentyFiveDaysThenItIsReadInSecondsWithoutOverflow() {
        // 30 days are more milliseconds than an int can hold
        assertEquals(30 * 24 * 60 * 60, Server.globalSessionExpirySeconds(configWithExpiration("30d")));
    }

    @Test
    public void givenPersistentClientExpirationLongerThanTheMaximumThenItIsLimitedToTheMaximum() {
        assertEquals(INFINITE_EXPIRY, Server.globalSessionExpirySeconds(configWithExpiration("100000d")));
    }

    private static IConfig configWithExpiration(String expiration) {
        final Properties properties = new Properties();
        if (expiration != null) {
            properties.setProperty(IConfig.PERSISTENT_CLIENT_EXPIRATION_PROPERTY_NAME, expiration);
        }
        return new MemoryConfig(properties);
    }
}

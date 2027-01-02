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
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;

import java.util.Locale;
import java.util.Optional;
import java.util.Properties;

class BrokerConfiguration {

    private final boolean peerCertificateAsUsername;
    private final boolean allowZeroByteClientId;
    private final boolean checkRetainSource;
    private final int bufferFlushMillis;
    private final int topicAliasMaximum;
    // integer max value means that the property is unset
    private int receiveMaximum;
    private Optional<Integer> serverKeepAlive = Optional.empty();
    private IConfig config;

    BrokerConfiguration(IConfig props) {
        this.config = props;
        peerCertificateAsUsername = props.boolProp(IConfig.PEER_CERTIFICATE_AS_USERNAME, false);
        allowZeroByteClientId = props.boolProp(BrokerConstants.ALLOW_ZERO_BYTE_CLIENT_ID_PROPERTY_NAME, false);
        checkRetainSource = props.boolProp(IConfig.CHECK_RETAIN_SOURCE_PROPERTY_NAME, true);

        // BUFFER_FLUSH_MS_PROPERTY_NAME has precedence over the deprecated IMMEDIATE_BUFFER_FLUSH_PROPERTY_NAME
        final String bufferFlushMillisProp = props.getProperty(BrokerConstants.BUFFER_FLUSH_MS_PROPERTY_NAME);
        if (bufferFlushMillisProp != null && !bufferFlushMillisProp.isEmpty()) {
            switch (bufferFlushMillisProp.toLowerCase(Locale.ROOT)) {
                case "immediate":
                    bufferFlushMillis = BrokerConstants. IMMEDIATE_BUFFER_FLUSH;
                    break;
                case "full":
                    bufferFlushMillis = BrokerConstants.NO_BUFFER_FLUSH;
                    break;
                default:
                    final String errorMsg = String.format("Can't state value of %s property. Has to be 'immediate', " +
                        "'full' or a number >= -1, found %s", BrokerConstants.BUFFER_FLUSH_MS_PROPERTY_NAME, bufferFlushMillisProp);
                    try {
                        bufferFlushMillis = Integer.parseInt(bufferFlushMillisProp);
                        if (bufferFlushMillis < -1) {
                            throw new IllegalArgumentException(errorMsg);
                        }
                    } catch (NumberFormatException ex) {
                        throw new IllegalArgumentException(errorMsg);
                    }
            }
        } else {
            if (props.boolProp(BrokerConstants.IMMEDIATE_BUFFER_FLUSH_PROPERTY_NAME, true)) {
                bufferFlushMillis = BrokerConstants.IMMEDIATE_BUFFER_FLUSH;
            } else {
                bufferFlushMillis = BrokerConstants.NO_BUFFER_FLUSH;
            }
        }

        receiveMaximum = props.intProp(IConfig.RECEIVE_MAXIMUM, BrokerConstants.RECEIVE_MAXIMUM);

        topicAliasMaximum = props.intProp(IConfig.TOPIC_ALIAS_MAXIMUM_PROPERTY_NAME, BrokerConstants.DISABLED_TOPIC_ALIAS);

        if (props.getProperty(IConfig.SERVER_KEEP_ALIVE_PROPERTY_NAME) != null) {
            serverKeepAlive = Optional.of((int) props.durationProp(IConfig.SERVER_KEEP_ALIVE_PROPERTY_NAME).toMillis() / 1_000);
        }
    }

    // test method
    public BrokerConfiguration(boolean allowAnonymous, boolean allowZeroByteClientId,
                               int bufferFlushMillis) {
        this(allowAnonymous, false, allowZeroByteClientId,
            bufferFlushMillis);
    }

    // test method
    public BrokerConfiguration(boolean allowAnonymous, boolean peerCertificateAsUsername, boolean allowZeroByteClientId,
                               int bufferFlushMillis) {
        this(allowAnonymous, peerCertificateAsUsername, allowZeroByteClientId,
            bufferFlushMillis, BrokerConstants.INFLIGHT_WINDOW_SIZE);
    }

    // test method
    public BrokerConfiguration(boolean allowAnonymous, boolean peerCertificateAsUsername, boolean allowZeroByteClientId,
                               int bufferFlushMillis, int receiveMaximum) {
        this(allowAnonymous, peerCertificateAsUsername, allowZeroByteClientId,
            bufferFlushMillis, receiveMaximum, BrokerConstants.DISABLED_TOPIC_ALIAS);
    }

    // test method
    public BrokerConfiguration(boolean allowAnonymous, boolean peerCertificateAsUsername, boolean allowZeroByteClientId,
                               int bufferFlushMillis, int receiveMaximum,
                               int topicAliasMaximum) {
        this.config = new MemoryConfig(new Properties());
        this.config.setProperty(IConfig.ALLOW_ANONYMOUS.key(), Boolean.valueOf(allowAnonymous).toString());
        this.peerCertificateAsUsername = peerCertificateAsUsername;
        this.allowZeroByteClientId = allowZeroByteClientId;
        this.checkRetainSource = true;
        this.bufferFlushMillis = bufferFlushMillis;
        this.receiveMaximum = receiveMaximum;
        this.topicAliasMaximum = topicAliasMaximum;
    }
    
    public IConfig config() {
        return config;
    }

    public boolean isAllowAnonymous() {
        return config.boolProp(IConfig.ALLOW_ANONYMOUS.key(), true);
    }

    public boolean isPeerCertificateAsUsername() {
        return peerCertificateAsUsername;
    }

    public boolean isAllowZeroByteClientId() {
        return allowZeroByteClientId;
    }

    public boolean isCheckRetainSource() {
        return checkRetainSource;
    }

    public int getBufferFlushMillis() {
        return bufferFlushMillis;
    }

    public int receiveMaximum() {
        return receiveMaximum;
    }

    public int topicAliasMaximum() {
        return topicAliasMaximum;
    }

    public Optional<Integer> getServerKeepAlive() {
        return serverKeepAlive;
    }
}

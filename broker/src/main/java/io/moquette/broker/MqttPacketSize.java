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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;

/**
 * Size in bytes of a PUBLISH packet as it's encoded on the wire, to verify it against the Maximum Packet Size
 * announced by a MQTT5 client [MQTT-3.1.2-24]. It follows the encoding of Netty's MqttEncoder.
 */
final class MqttPacketSize {

    private MqttPacketSize() {
    }

    static long ofPublish(String topic, MqttQoS qos, ByteBuf payload, boolean mqtt5,
                          MqttProperties.MqttProperty... properties) {
        long remainingLength = 2 + ByteBufUtil.utf8Bytes(topic);
        if (qos.value() > 0) {
            // packet identifier
            remainingLength += 2;
        }
        if (mqtt5) {
            final long propertiesLength = propertiesLength(properties);
            remainingLength += variableByteIntegerLength(propertiesLength) + propertiesLength;
        }
        remainingLength += payload.readableBytes();
        // fixed header: packet type and flags byte, then the remaining length
        return 1 + variableByteIntegerLength(remainingLength) + remainingLength;
    }

    private static long propertiesLength(MqttProperties.MqttProperty... properties) {
        // the properties as MQTTConnection.createPublishMessage collects them: a property id that repeats replaces
        // the previous one, user properties and subscription identifiers add up
        final MqttProperties collected = new MqttProperties();
        for (MqttProperties.MqttProperty property : properties) {
            collected.add(property);
        }
        long length = 0;
        for (MqttProperties.MqttProperty property : collected.listAll()) {
            length += propertyLength(property);
        }
        return length;
    }

    private static long propertyLength(MqttProperties.MqttProperty property) {
        final int id = property.propertyId();
        final long idLength = variableByteIntegerLength(id);
        if (property instanceof MqttProperties.UserProperties) {
            // listAll() returns all the user properties as one UserProperties, each pair is encoded with its id
            long length = 0;
            for (MqttProperties.StringPair pair : ((MqttProperties.UserProperties) property).value()) {
                length += idLength + stringLength(pair.key) + stringLength(pair.value);
            }
            return length;
        }
        if (property instanceof MqttProperties.StringProperty) {
            return idLength + stringLength(((MqttProperties.StringProperty) property).value());
        }
        if (property instanceof MqttProperties.BinaryProperty) {
            return idLength + 2 + ((MqttProperties.BinaryProperty) property).value().length;
        }
        if (property instanceof MqttProperties.IntegerProperty) {
            return idLength + integerPropertyLength(id, ((MqttProperties.IntegerProperty) property).value());
        }
        throw new IllegalArgumentException("Unknown property type: " + property.getClass());
    }

    private static long integerPropertyLength(int id, int value) {
        switch (MqttProperties.MqttPropertyType.valueOf(id)) {
            case PAYLOAD_FORMAT_INDICATOR:
            case REQUEST_PROBLEM_INFORMATION:
            case REQUEST_RESPONSE_INFORMATION:
            case MAXIMUM_QOS:
            case RETAIN_AVAILABLE:
            case WILDCARD_SUBSCRIPTION_AVAILABLE:
            case SUBSCRIPTION_IDENTIFIER_AVAILABLE:
            case SHARED_SUBSCRIPTION_AVAILABLE:
                return 1;
            case SERVER_KEEP_ALIVE:
            case RECEIVE_MAXIMUM:
            case TOPIC_ALIAS_MAXIMUM:
            case TOPIC_ALIAS:
                return 2;
            case SUBSCRIPTION_IDENTIFIER:
                return variableByteIntegerLength(value);
            default:
                // PUBLICATION_EXPIRY_INTERVAL, SESSION_EXPIRY_INTERVAL, WILL_DELAY_INTERVAL, MAXIMUM_PACKET_SIZE
                return 4;
        }
    }

    /**
     * UTF-8 encoded string: two bytes of length, then the bytes. Netty's encoder writes a null string as an empty one.
     */
    private static long stringLength(String value) {
        return 2 + (value == null ? 0 : ByteBufUtil.utf8Bytes(value));
    }

    private static int variableByteIntegerLength(long value) {
        int length = 1;
        while (value > 127) {
            value >>>= 7;
            length++;
        }
        return length;
    }
}

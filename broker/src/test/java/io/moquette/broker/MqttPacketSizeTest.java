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
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The size computed for a PUBLISH is the one of the packet encoded by Netty's MqttEncoder.
 */
public class MqttPacketSizeTest {

    @Test
    public void givenMqtt3PublishThenTheSizeIsTheEncodedOne() {
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_3_1_1, MqttQoS.AT_MOST_ONCE, "a/topic", 10);
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_3_1_1, MqttQoS.AT_LEAST_ONCE, "a/topic/with/àccents", 10);
        // remaining length on more bytes
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_3_1_1, MqttQoS.EXACTLY_ONCE, "a/topic", 20_000);
    }

    @Test
    public void givenMqtt5PublishWithPropertiesThenTheSizeIsTheEncodedOne() {
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.AT_MOST_ONCE, "a/topic", 10);
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.AT_LEAST_ONCE, "a/topic", 10,
            new MqttProperties.IntegerProperty(MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1),
            new MqttProperties.IntegerProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 60),
            new MqttProperties.IntegerProperty(MqttPropertyType.TOPIC_ALIAS.value(), 3),
            new MqttProperties.IntegerProperty(MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 300),
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), "text/plain"),
            new MqttProperties.StringProperty(MqttPropertyType.RESPONSE_TOPIC.value(), "response/topic"),
            new MqttProperties.BinaryProperty(MqttPropertyType.CORRELATION_DATA.value(), new byte[]{1, 2, 3}),
            new MqttProperties.UserProperties(Arrays.asList(
                new MqttProperties.StringPair("key", "value"), new MqttProperties.StringPair("other", "välue"))));
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.EXACTLY_ONCE, "a/topic", 20_000,
            new MqttProperties.UserProperty("key", "value"));
    }

    @Test
    public void givenMqtt5PublishWithPropertiesLongerThan127BytesThenTheSizeIsTheEncodedOne() {
        // the length of the properties is a variable byte integer, on two bytes from 128
        final char[] longValue = new char[200];
        Arrays.fill(longValue, 'v');
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.AT_LEAST_ONCE, "a/topic", 10,
            new MqttProperties.UserProperty("key", new String(longValue)),
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), "text/plain"));
    }

    @Test
    public void givenMqtt5PublishWithARepeatedPropertyThenTheSizeIsTheEncodedOne() {
        // a repeated id replaces the previous one, subscription identifiers and user properties add up
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.AT_LEAST_ONCE, "a/topic", 10,
            new MqttProperties.IntegerProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 60),
            new MqttProperties.IntegerProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 30),
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), "a long content type"),
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), "short"),
            new MqttProperties.IntegerProperty(MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 1),
            new MqttProperties.IntegerProperty(MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value(), 200),
            new MqttProperties.UserProperty("key", "value"),
            new MqttProperties.UserProperty("key", "value"));
    }

    @Test
    public void givenMqtt5PublishWithNullStringsThenTheSizeIsTheEncodedOne() {
        // Netty's encoder writes a null string as an empty one
        verifySizeIsTheEncodedOne(MqttVersion.MQTT_5, MqttQoS.AT_LEAST_ONCE, "a/topic", 10,
            new MqttProperties.UserProperty("key", null),
            new MqttProperties.StringProperty(MqttPropertyType.CONTENT_TYPE.value(), null));
    }

    private static void verifySizeIsTheEncodedOne(MqttVersion version, MqttQoS qos, String topic, int payloadSize,
                                                  MqttProperties.MqttProperty... properties) {
        final ByteBuf payload = Unpooled.wrappedBuffer(new byte[payloadSize]);
        final long computed = MqttPacketSize.ofPublish(topic, qos, payload, version == MqttVersion.MQTT_5, properties);

        final EmbeddedChannel channel = new EmbeddedChannel(MqttEncoder.INSTANCE);
        // the encoder takes the protocol version from the CONNECT it encodes
        channel.writeOutbound(MqttMessageBuilders.connect().clientId("client").protocolVersion(version).build());
        ((ByteBuf) channel.readOutbound()).release();
        final MqttProperties mqttProperties = new MqttProperties();
        for (MqttProperties.MqttProperty property : properties) {
            mqttProperties.add(property);
        }
        final MqttPublishMessage publish = MqttMessageBuilders.publish()
            .topicName(topic)
            .qos(qos)
            .messageId(qos == MqttQoS.AT_MOST_ONCE ? 0 : 1)
            .properties(mqttProperties)
            .payload(payload)
            .build();
        channel.writeOutbound(publish);
        final ByteBuf encoded = channel.readOutbound();
        try {
            assertEquals(encoded.readableBytes(), computed,
                "Computed size of PUBLISH " + version + " " + qos + " on " + topic);
        } finally {
            encoded.release();
            payload.release();
            channel.finishAndReleaseAll();
        }
    }
}

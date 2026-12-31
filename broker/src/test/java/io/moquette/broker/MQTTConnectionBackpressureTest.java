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

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import org.junit.jupiter.api.Test;

import static io.moquette.BrokerConstants.NO_BUFFER_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class MQTTConnectionBackpressureTest {

    @Test
    public void testControlPacketsAreWrittenWhenChannelIsNotWritable() {
        NonWritableEmbeddedChannel channel = new NonWritableEmbeddedChannel();
        MQTTConnection connection = new MQTTConnection(
            channel, new BrokerConfiguration(true, false, NO_BUFFER_FLUSH), null, null, null);

        connection.sendPubAck(1);
        connection.sendPubRec(2);
        connection.sendPubRel(3);
        connection.sendPubCompMessage(4);

        channel.flushOutbound();
        assertControlPacket(channel.readOutbound(), MqttMessageType.PUBACK, 1);
        assertControlPacket(channel.readOutbound(), MqttMessageType.PUBREC, 2);
        assertControlPacket(channel.readOutbound(), MqttMessageType.PUBREL, 3);
        assertControlPacket(channel.readOutbound(), MqttMessageType.PUBCOMP, 4);
    }

    private static void assertControlPacket(MqttMessage message, MqttMessageType expectedType, int expectedPacketId) {
        assertNotNull(message, "Expected " + expectedType + " to be written");
        assertEquals(expectedType, message.fixedHeader().messageType());
        assertEquals(expectedPacketId, ((MqttMessageIdVariableHeader) message.variableHeader()).messageId());
    }

    private static final class NonWritableEmbeddedChannel extends EmbeddedChannel {

        @Override
        public boolean isWritable() {
            return false;
        }
    }
}

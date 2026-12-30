package io.moquette.broker;

import io.moquette.broker.subscriptions.Topic;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;

import java.io.Serializable;
import java.time.Instant;
import java.util.Optional;

public class RetainedMessage /*implements Serializable*/{

    private final Topic topic;
    private final MqttQoS qos;
    private final byte[] payload;
    private final MqttProperties.MqttProperty[] properties;
    private Instant expiryTime;
    // identity of the publisher, used to re-check its write authorization when delivering the retained message.
    // null only for messages stored by versions that didn't track the publisher.
    private final SourceIdentity source;

    public RetainedMessage(Topic topic, MqttQoS qos, byte[] payload, MqttProperties.MqttProperty[] properties,
                           SourceIdentity source) {
        this.topic = topic;
        this.qos = qos;
        this.payload = payload;
        this.properties = properties;
        this.source = source;
    }

    public RetainedMessage(Topic topic, MqttQoS qos, byte[] rawPayload, MqttProperties.MqttProperty[] properties,
                           Instant expiryTime, SourceIdentity source) {
        this(topic, qos, rawPayload, properties, source);
        this.expiryTime = expiryTime;
    }

    public Topic getTopic() {
        return topic;
    }

    public MqttQoS qosLevel() {
        return qos;
    }

    public byte[] getPayload() {
        return payload;
    }

    public Instant getExpiryTime() {
        return expiryTime;
    }

    public MqttProperties.MqttProperty[] getMqttProperties() {
        return properties;
    }

    /**
     * @return the identity of the publisher, empty if the message was stored without tracking the publisher.
     * */
    public Optional<SourceIdentity> getSource() {
        return Optional.ofNullable(source);
    }
}

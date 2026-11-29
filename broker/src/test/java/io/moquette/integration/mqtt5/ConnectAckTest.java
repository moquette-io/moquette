package io.moquette.integration.mqtt5;

import io.moquette.BrokerConstants;
import io.moquette.broker.config.FluentConfig;
import io.moquette.broker.config.IConfig;
import io.moquette.testclient.Client;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;


import static io.moquette.BrokerConstants.INFLIGHT_WINDOW_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

public class ConnectAckTest extends  AbstractServerIntegrationTest {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectAckTest.class);
    public static final int EXPECTED_TOPIC_ALIAS_MX = 7;
    private MqttConnAckMessage connAck;

    @Override
    public String clientName() {
        return "client";
    }

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        stopServer();
        IConfig config = new FluentConfig()
            .dataPath(dbPath)
            .enablePersistence()
            .port(1883)
            .disableTelemetry()
            .persistentQueueType(FluentConfig.PersistentQueueType.SEGMENTED)
            .topicAliasMaximum(EXPECTED_TOPIC_ALIAS_MX)
            .build();
        startServer(config);

        // Reconnect the TCP
        lowLevelClient = new Client("localhost").clientId(clientName());

        connAck = lowLevelClient.connectV5();
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, connAck.variableHeader().connectReturnCode(), "Client connected");
    }

    private <T> void verifyProperty(MqttPropertyType propertyType, MqttProperties props, T expectedValue, String comment) {
        final MqttProperties.MqttProperty<Integer> property = props.getProperty(propertyType.value());
        assertEquals(expectedValue, property.value(), comment);
    }
    private void verifyNotSet(MqttPropertyType propertyType, MqttProperties props, String message) {
        assertNull(props.getProperty(propertyType.value()), message);
    }

    @Test
    public void testAckResponseProperties() {
        final MqttProperties ackProps = connAck.variableHeader().properties();
        // the CONNECT didn't request a session expiry and the broker uses the global one, by default infinite
        verifyProperty(MqttPropertyType.SESSION_EXPIRY_INTERVAL, ackProps, BrokerConstants.INFINITE_SESSION_EXPIRY, "Session expiry is infinite");
        verifyNotSet(MqttPropertyType.MAXIMUM_QOS, ackProps, "Maximum QoS is not set => QoS 2 ready");
        verifyProperty(MqttPropertyType.RETAIN_AVAILABLE, ackProps, 1, "Retain feature is available");
        verifyNotSet(MqttPropertyType.MAXIMUM_PACKET_SIZE, ackProps, "Maximum packet size is the one defined by specs");
        verifyProperty(MqttPropertyType.TOPIC_ALIAS_MAXIMUM, ackProps, EXPECTED_TOPIC_ALIAS_MX, "Topic alias is available");
        verifyProperty(MqttPropertyType.WILDCARD_SUBSCRIPTION_AVAILABLE, ackProps, 1, "Wildcard subscription feature is available");
        verifyProperty(MqttPropertyType.SUBSCRIPTION_IDENTIFIER_AVAILABLE, ackProps, 1, "Subscription feature is available");
        verifyProperty(MqttPropertyType.SHARED_SUBSCRIPTION_AVAILABLE, ackProps, 1, "Shared subscription feature is available");
        verifyNotSet(MqttPropertyType.AUTHENTICATION_METHOD, ackProps, "No auth method available");
        verifyNotSet(MqttPropertyType.AUTHENTICATION_DATA, ackProps, "No auth data available");
    }

    @Test
    public void givenConnectWithCleanStartAndNoSessionExpiryThenTheConnAckDoesNotAnnounceAnExpiry()
        throws InterruptedException {
        Client client = new Client("localhost").clientId("clean_start_client");
        try {
            final MqttConnAckMessage ack = connect(client, "clean_start_client", true, null);

            // the session ends with the connection as the client requested, nothing to tell (MQTT5 3.2.2.3.2)
            verifyNotSet(MqttPropertyType.SESSION_EXPIRY_INTERVAL, ack.variableHeader().properties(),
                "The broker uses the session expiry requested by the client");
        } finally {
            client.shutdownConnection();
        }
    }

    @Test
    public void givenConnectWithSessionExpiryAcceptedAsRequestedThenTheConnAckDoesNotAnnounceIt()
        throws InterruptedException {
        Client client = new Client("localhost").clientId("requesting_expiry_client");
        try {
            final MqttConnAckMessage ack = connect(client, "requesting_expiry_client", false, 100);

            verifyNotSet(MqttPropertyType.SESSION_EXPIRY_INTERVAL, ack.variableHeader().properties(),
                "The broker uses the session expiry requested by the client");
        } finally {
            client.shutdownConnection();
        }
    }

    @Test
    public void givenConnectWithTheLargestFiniteSessionExpiryThenTheConnAckDoesNotAnnounceANeverExpiringOne()
        throws InterruptedException {
        // 0x7FFFFFFF seconds is granted as requested: it's not the broker's infinite expiry
        Client client = new Client("localhost").clientId("largest_expiry_client");
        try {
            final MqttConnAckMessage ack = connect(client, "largest_expiry_client", false, Integer.MAX_VALUE);

            verifyNotSet(MqttPropertyType.SESSION_EXPIRY_INTERVAL, ack.variableHeader().properties(),
                "The broker uses the session expiry requested by the client");
        } finally {
            client.shutdownConnection();
        }
    }

    @Test
    public void givenConnectWithSessionExpiryOverTheGlobalOneThenTheConnAckAnnouncesTheOneUsed() throws Exception {
        stopServer();
        IConfig config = new FluentConfig()
            .dataPath(dbPath)
            .enablePersistence()
            .port(1883)
            .disableTelemetry()
            .persistentQueueType(FluentConfig.PersistentQueueType.SEGMENTED)
            .persistentClientExpiration("60s")
            .build();
        startServer(config);

        Client client = new Client("localhost").clientId("limited_expiry_client");
        try {
            final MqttConnAckMessage ack = connect(client, "limited_expiry_client", false, 3600);

            verifyProperty(MqttPropertyType.SESSION_EXPIRY_INTERVAL, ack.variableHeader().properties(), 60,
                "The broker limits the session expiry to the configured one and tells it");
        } finally {
            client.shutdownConnection();
        }
    }

    @Test
    public void givenRefusedConnectThenTheConnAckDoesNotAnnounceASessionExpiry() throws InterruptedException {
        Client client = new Client("localhost").clientId("refused_client");
        try {
            // a will payload declared UTF-8 that isn't: refused with 0x99
            final MqttProperties willProperties = new MqttProperties();
            willProperties.add(new MqttProperties.IntegerProperty(
                MqttPropertyType.PAYLOAD_FORMAT_INDICATOR.value(), 1));
            client.sendMessage(MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId("refused_client")
                .willFlag(true)
                .willTopic("refused/will")
                .willMessage(new byte[] {(byte) 0xC3, (byte) 0x28})
                .willProperties(willProperties)
                .build());
            final MqttMessage ack = client.receiveNextMessage(Duration.ofSeconds(2));
            assertNotNull(ack, "CONNACK must be received");
            final MqttConnAckMessage refusal = (MqttConnAckMessage) ack;
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PAYLOAD_FORMAT_INVALID,
                refusal.variableHeader().connectReturnCode(), "The CONNECT must be refused");
            verifyNotSet(MqttPropertyType.SESSION_EXPIRY_INTERVAL, refusal.variableHeader().properties(),
                "A refused CONNACK doesn't announce a session expiry");
        } finally {
            client.shutdownConnection();
        }
    }

    private static MqttConnAckMessage connect(Client client, String clientId, boolean cleanStart, Integer sessionExpiry)
        throws InterruptedException {
        final MqttProperties connectProperties = new MqttProperties();
        if (sessionExpiry != null) {
            connectProperties.add(new MqttProperties.IntegerProperty(
                MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), sessionExpiry));
        }
        client.sendMessage(MqttMessageBuilders.connect()
            .protocolVersion(MqttVersion.MQTT_5)
            .clientId(clientId)
            .cleanSession(cleanStart)
            .keepAlive(60)
            .properties(connectProperties)
            .build());
        final MqttMessage ack = client.receiveNextMessage(Duration.ofSeconds(2));
        assertNotNull(ack, "CONNACK must be received");
        final MqttConnAckMessage ackMessage = (MqttConnAckMessage) ack;
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, ackMessage.variableHeader().connectReturnCode(),
            "Client connected");
        return ackMessage;
    }

    @Test
    public void testAssignedClientIdentifier() throws InterruptedException {
        Client unnamedClient = new Client("localhost").clientId("");
        connAck = unnamedClient.connectV5();
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, connAck.variableHeader().connectReturnCode(), "Client connected");
        final MqttProperties ackProps = connAck.variableHeader().properties();
        final MqttProperties.MqttProperty<String> property = ackProps.getProperty(MqttPropertyType.ASSIGNED_CLIENT_IDENTIFIER.value());
        final int clientServerGeneratedSize = 32;
        assertEquals(clientServerGeneratedSize, property.value().length(), "Server assigned client ID");
    }
}

package io.moquette.integration.mqtt5;

import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;

public class SubscriptionWithIdentifierTest extends AbstractSubscriptionIntegrationTest {

    @Override
    public String clientName() {
        return "subscriber";
    }

    @Test
    public void givenNonSharedSubscriptionWithIdentifierWhenPublishMatchedThenReceivesTheOriginalIdentifier() throws InterruptedException {
        connectLowLevel();

        // subscribe with an identifier
        MqttMessage received = lowLevelClient.subscribeWithIdentifier("/metrics/measures/temp",
            MqttQoS.AT_LEAST_ONCE, 123, Duration.ofMillis(400));
        verifyOfType(received, MqttMessageType.SUBACK);

        Mqtt5BlockingClient publisher = createPublisherClient();
        publisher.publishWith()
            .topic("/metrics/measures/temp")
            .payload("17C°".getBytes(StandardCharsets.UTF_8))
            .send();

        // receive a publish message on the subscribed topic
        Awaitility.await()
            .atMost(2, TimeUnit.SECONDS)
            .until(lowLevelClient::hasReceivedMessages);
        MqttMessage mqttMsg = lowLevelClient.receiveNextMessage(Duration.ofSeconds(1));
        verifyOfType(mqttMsg, MqttMessageType.PUBLISH);
        MqttPublishMessage mqttPublish = (MqttPublishMessage) mqttMsg;
        verifySubscriptionIdentifier(123, mqttPublish);
        assertTrue(mqttPublish.release(), "Reference of publish should be released");
    }

    @Test
    public void givenOverlappingSubscriptionsWithIdentifiersWhenPublishMatchedThenReceivesOneCopyWithAllTheIdentifiers() throws InterruptedException {
        connectLowLevel();

        // two subscriptions of the same client that overlap on the published topic
        verifyOfType(lowLevelClient.subscribeWithIdentifier("/metrics/measures/temp",
            MqttQoS.AT_LEAST_ONCE, 123, Duration.ofMillis(400)), MqttMessageType.SUBACK);
        verifyOfType(lowLevelClient.subscribeWithIdentifier("/metrics/+/temp",
            MqttQoS.AT_LEAST_ONCE, 456, Duration.ofMillis(400)), MqttMessageType.SUBACK);

        Mqtt5BlockingClient publisher = createPublisherClient();
        publisher.publishWith()
            .topic("/metrics/measures/temp")
            .payload("17C°".getBytes(StandardCharsets.UTF_8))
            .send();

        Awaitility.await()
            .atMost(2, TimeUnit.SECONDS)
            .until(lowLevelClient::hasReceivedMessages);
        MqttMessage mqttMsg = lowLevelClient.receiveNextMessage(Duration.ofSeconds(1));
        verifyOfType(mqttMsg, MqttMessageType.PUBLISH);
        MqttPublishMessage mqttPublish = (MqttPublishMessage) mqttMsg;
        // MQTT-3.3.4-4 a single copy contains the identifiers of all the matching subscriptions
        List<Integer> identifiers = mqttPublish.variableHeader().properties()
            .getProperties(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value())
            .stream()
            .map(property -> (Integer) property.value())
            .collect(Collectors.toList());
        assertThat(identifiers).containsExactlyInAnyOrder(123, 456);
        assertTrue(mqttPublish.release(), "Reference of publish should be released");
        assertNull(lowLevelClient.receiveNextMessage(Duration.ofMillis(200)), "Only one copy must be sent");
    }

    private static void verifySubscriptionIdentifier(int expectedSubscriptionIdentifier, MqttPublishMessage publish) {
        MqttProperties.MqttProperty<Integer> subscriptionIdentifierProperty = publish.variableHeader()
            .properties()
            .getProperty(MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value());
        assertNotNull(subscriptionIdentifierProperty, "subscription identifier property must be present");
        assertEquals(expectedSubscriptionIdentifier, subscriptionIdentifierProperty.value());
    }

    @Test
    public void givenNonSharedSubscriptionWithIdentifierWhenRetainedMessageMatchedThenReceivesTheOriginalIdentifier() throws InterruptedException {
        // send a retained publish
        Mqtt5BlockingClient publisher = createPublisherClient();
        publisher.publishWith()
            .topic("/metrics/measures/temp")
            .payload("17C°".getBytes(StandardCharsets.UTF_8))
            .retain(true)
            .qos(MqttQos.AT_LEAST_ONCE) // WARN: only QoS1 and QoS2 are effectively retained
            .send();
        publisher.disconnect();
        Thread.sleep(500); // give time to close the connection and save the message as retained

        connectLowLevel();

        // subscribe with an identifier
        MqttMessage received = lowLevelClient.subscribeWithIdentifier("/metrics/measures/temp",
            MqttQoS.AT_LEAST_ONCE, 123);
        verifyOfType(received, MqttMessageType.SUBACK);

        // receive a publish message on the subscribed topic
        Awaitility.await()
            .atMost(2, TimeUnit.SECONDS)
            .until(lowLevelClient::hasReceivedMessages);
        MqttMessage mqttMsg = lowLevelClient.receiveNextMessage(Duration.ofSeconds(1));
        verifyOfType(mqttMsg, MqttMessageType.PUBLISH);
        MqttPublishMessage mqttPublish = (MqttPublishMessage) mqttMsg;
        verifySubscriptionIdentifier(123, mqttPublish);
        assertTrue(mqttPublish.release(), "Reference of publish should be released");
    }
}

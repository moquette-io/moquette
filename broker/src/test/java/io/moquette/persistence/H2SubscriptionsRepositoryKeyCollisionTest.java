package io.moquette.persistence;

import io.moquette.broker.subscriptions.Subscription;
import io.moquette.broker.subscriptions.Topic;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that distinct (clientId, topicFilter) pairs never clash in the store, even if
 * clientId or topic filter contain the "-" character.
 * See GHSA-26q2-43x6-q273.
 */
class H2SubscriptionsRepositoryKeyCollisionTest extends H2BaseTest {

    private static final MqttSubscriptionOption OPTION = MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE);

    private H2SubscriptionsRepository sut;

    @BeforeEach
    @Override
    public void setUp() {
        super.setUp();
        sut = new H2SubscriptionsRepository(mvStore);
    }

    private static Subscription sub(String clientId, String topic) {
        return new Subscription(clientId, Topic.asTopic(topic), OPTION);
    }

    // both pairs used to produce the key "home/sensors-temp-alice"
    private final Subscription victim = sub("temp-alice", "home/sensors");
    private final Subscription attacker = sub("alice", "home/sensors-temp");

    @Test
    public void subscriptionsWithHyphenInClientIdOrTopicDoNotOverwriteEachOther() {
        sut.addNewSubscription(victim);
        sut.addNewSubscription(attacker);

        Set<Subscription> subs = sut.listAllSubscriptions();
        assertThat(subs).as("both subscriptions must be persisted").containsExactlyInAnyOrder(victim, attacker);
    }

    @Test
    public void removingASubscriptionDoesNotRemoveAnotherWithCollidingKey() {
        sut.addNewSubscription(victim);
        sut.addNewSubscription(attacker);

        sut.removeSubscription(attacker.getTopicFilter().toString(), attacker.getClientId());

        assertThat(sut.listAllSubscriptions()).as("victim's subscription must survive").containsExactly(victim);
    }

    @Test
    public void removingANonExistingSubscriptionDoesNotRemoveAnotherWithCollidingKey() {
        sut.addNewSubscription(victim);

        sut.removeSubscription(attacker.getTopicFilter().toString(), attacker.getClientId());

        assertThat(sut.listAllSubscriptions()).containsExactly(victim);
    }

    @Test
    public void legacySubscriptionsAreMigratedToNewKeyFormat() {
        // write using the legacy map, then reopen the repository
        sut.addNewSubscription(victim);
        mvStore.removeMap("subscriptions_by_client_and_filter");
        org.h2.mvstore.MVMap<String, Subscription> legacy = mvStore.openMap("subscriptions",
            new org.h2.mvstore.MVMap.Builder<String, Subscription>().valueType(
                new H2SubscriptionsRepository.SubscriptionValueType()));
        legacy.put("home/sensors-temp-alice", victim);

        H2SubscriptionsRepository reopened = new H2SubscriptionsRepository(mvStore);

        assertThat(reopened.listAllSubscriptions()).containsExactly(victim);
        assertThat(mvStore.hasMap("subscriptions")).isFalse();
    }
}

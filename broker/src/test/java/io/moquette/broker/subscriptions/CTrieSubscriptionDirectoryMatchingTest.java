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
package io.moquette.broker.subscriptions;


import io.moquette.broker.ISubscriptionsRepository;
import io.moquette.persistence.MemorySubscriptionsRepository;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscriptionOption;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static io.moquette.broker.subscriptions.CTrieSharedSubscriptionDirectoryMatchingTest.asOption;
import static io.moquette.broker.subscriptions.Topic.asTopic;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;

public class CTrieSubscriptionDirectoryMatchingTest extends CTrieSubscriptionDirectMatchingCommon {

    @Test
    public void testMatchSimple() {
        sut.add(new Subscription("TempSensor1", asTopic("/"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).isEmpty();

        sut.add(new Subscription("TempSensor1", asTopic("/finance"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).isEmpty();

        assertThat(sut.matchWithoutQosSharpening(asTopic("/finance"))).contains(SubscriptionTestUtils.asSubscription("TempSensor1", "/finance"));
        assertThat(sut.matchWithoutQosSharpening(asTopic("/"))).contains(SubscriptionTestUtils.asSubscription("TempSensor1", "/"));
    }

    @Test
    public void testMatchingDeepMulti_one_layer() {
        sut.add(new Subscription("AllSensor1", asTopic("#"), null));
        sut.add(new Subscription("FinanceSensor", asTopic("finance/#"), null));

        // Verify
        Subscription anySub = SubscriptionTestUtils.asSubscription("AllSensor1", "#");
        Subscription financeAnySub = SubscriptionTestUtils.asSubscription("FinanceSensor", "finance/#");
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance/stock")))
            .containsExactlyInAnyOrder(financeAnySub, anySub);
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance/stock/ibm")))
            .containsExactlyInAnyOrder(financeAnySub, anySub);
    }

    @Test
    public void testMatchSimpleMulti() {
        Subscription anySub = SubscriptionTestUtils.asSubscription("TempSensor1", "#");
        sut.add(new Subscription("TempSensor1", asTopic("#"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).contains(anySub);

        Subscription financeAnySub = SubscriptionTestUtils.asSubscription("TempSensor1", "finance/#");
        sut.add(new Subscription("TempSensor1", asTopic("finance/#"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).containsExactlyInAnyOrder(financeAnySub, anySub);
    }

    @Test
    public void testMatchingDeepMulti_two_layer() {
        sut.add(new Subscription("FinanceSensor", asTopic("finance/stock/#"), null));

        // Verify
        Subscription financeAnySub = SubscriptionTestUtils.asSubscription("FinanceSensor", "finance/stock/#");
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance/stock/ibm"))).containsExactly(financeAnySub);
    }

    @Test
    public void testMatchSimpleSingle() {
        Subscription anySub = SubscriptionTestUtils.asSubscription("AnySensor", "+");
        sut.add(new Subscription("AnySensor", asTopic("+"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).containsExactly(anySub);

        Subscription financeOne = SubscriptionTestUtils.asSubscription("AnySensor", "finance/+");
        sut.add(new Subscription("AnySensor", asTopic("finance/+"), null));
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance/stock"))).containsExactly(financeOne);
    }

    @Test
    public void testMatchManySingle() {
        sut.add(new Subscription("AnySensor", asTopic("+/+"), null));

        // verify
        Subscription manySub = SubscriptionTestUtils.asSubscription("AnySensor", "+/+");
        assertThat(sut.matchWithoutQosSharpening(asTopic("/finance"))).contains(manySub);
    }

    @Test
    public void testMatchSlashSingle() {
        sut.add(new Subscription("AnySensor", asTopic("/+"), null));
        sut.add(new Subscription("AnySensor", asTopic("+"), null));

        // Verify
        Subscription slashPlusSub = SubscriptionTestUtils.asSubscription("AnySensor", "/+");
        Subscription anySub = SubscriptionTestUtils.asSubscription("AnySensor", "+");
        assertThat(sut.matchWithoutQosSharpening(asTopic("/finance"))).containsOnly(slashPlusSub);
        assertThat(sut.matchWithoutQosSharpening(asTopic("/finance"))).doesNotContain(anySub);
    }

    @Test
    public void testMatchManyDeepSingle() {
        sut.add(new Subscription("FinanceSensor1", asTopic("/finance/+/ibm"), null));
        sut.add(new Subscription("FinanceSensor2", asTopic("/+/stock/+"), null));

        // Verify
        Subscription slashPlusSub = SubscriptionTestUtils.asSubscription("FinanceSensor1", "/finance/+/ibm");
        Subscription slashPlusDeepSub = SubscriptionTestUtils.asSubscription("FinanceSensor2", "/+/stock/+");
        assertThat(sut.matchWithoutQosSharpening(asTopic("/finance/stock/ibm")))
            .containsExactlyInAnyOrder(slashPlusSub, slashPlusDeepSub);
    }

    @Test
    public void testMatchSimpleMulti_allTheTree() {
        sut.add(new Subscription("AnySensor1", asTopic("#"), null));

        assertThat(sut.matchWithoutQosSharpening(asTopic("finance"))).isNotEmpty();
        assertThat(sut.matchWithoutQosSharpening(asTopic("finance/ibm"))).isNotEmpty();
    }

    @Test
    public void rogerLightTopicMatches() {
        assertMatch("foo/bar", "foo/bar");
        assertMatch("foo/bar", "foo/bar");
        assertMatch("foo/+", "foo/bar");
        assertMatch("foo/+/baz", "foo/bar/baz");
        assertMatch("foo/+/#", "foo/bar/baz");
        assertMatch("#", "foo/bar/baz");

        assertNotMatch("foo/bar", "foo");
        assertNotMatch("foo/+", "foo/bar/baz");
        assertNotMatch("foo/+/baz", "foo/bar/bar");
        assertNotMatch("foo/+/#", "fo2/bar/baz");

        assertMatch("#", "/foo/bar");
        assertMatch("/#", "/foo/bar");
        assertNotMatch("/#", "foo/bar");

        assertMatch("foo//bar", "foo//bar");
        assertMatch("foo//+", "foo//bar");
        assertMatch("foo/+/+/baz", "foo///baz");
        assertMatch("foo/bar/+", "foo/bar/");
    }

    @Test
    public void givenTopicFilterStartingWithSingleWildcardDoesntMatchSpecialTopicNames() {
        assertNotMatch("+/monitor/clients", "$SYS/monitor/clients");
        assertMatch("outer/+/inner", "outer/$something/inner");
        assertMatch("$SYS/monitor/+", "$SYS/monitor/clients");
    }

    @Test
    public void givenTopicFilterStartingWithMultiWildcardDoesntMatchSpecialTopicNames() {
        assertNotMatch("#", "$SYS/monitor/clients");
        assertMatch("$SYS/#", "$SYS");
    }

    private void assertMatch(String topicFilter, String topicName) {
        sut = new CTrieSubscriptionDirectory();
        ISubscriptionsRepository sessionsRepository = new MemorySubscriptionsRepository();
        sut.init(sessionsRepository);

        sut.add(new Subscription("AnySensor1", asTopic(topicFilter), null));

        assertThat(sut.matchWithoutQosSharpening(asTopic(topicName))).isNotEmpty();
    }

    private void assertNotMatch(String topicFilter, String topicName) {
        sut = new CTrieSubscriptionDirectory();
        ISubscriptionsRepository sessionsRepository = new MemorySubscriptionsRepository();
        sut.init(sessionsRepository);

        sut.add(new Subscription("AnySensor1", asTopic(topicFilter), null));

        assertThat(sut.matchWithoutQosSharpening(asTopic(topicName))).isEmpty();
    }

    @Test
    public void testOverlappingSubscriptions() {
        Subscription genericSub = new Subscription("Sensor1", asTopic("a/+"), MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        this.sessionsRepository.addNewSubscription(genericSub);
        sut.add(new Subscription(genericSub.clientId, genericSub.topicFilterClient, genericSub.getOption()));

        Subscription specificSub = new Subscription("Sensor1", asTopic("a/b"), MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        this.sessionsRepository.addNewSubscription(specificSub);
        sut.add(new Subscription(specificSub.clientId, specificSub.topicFilterClient, specificSub.getOption()));

        //Exercise
        final List<Subscription> matchingForSpecific = sut.matchQosSharpening(asTopic("a/b"));

        // Verify
        assertThat(matchingForSpecific.size()).isEqualTo(1);
    }

    @Test
    public void removeSubscription_withDifferentClients_subscribedSameTopic() {
        sut.add(new Subscription("Sensor1", asTopic("/topic"), null));
        sut.add(new Subscription("Sensor2", asTopic("/topic"), null));

        // Exercise
        sut.removeSubscription(new Subscription("Sensor2", asTopic("/topic"), null));

        // Verify
        Subscription remainedSubscription = sut.matchWithoutQosSharpening(asTopic("/topic")).iterator().next();
        assertThat(remainedSubscription.clientId).isEqualTo("Sensor1");
        assertEquals("Sensor1", remainedSubscription.clientId);
    }

    @Test
    public void removeSubscription_sameClients_subscribedSameTopic() {
        sut.add(new Subscription("Sensor1", asTopic("/topic"), null));

        // Exercise
        sut.removeSubscription(new Subscription("Sensor1", asTopic("/topic"), null));

        // Verify
        final List<Subscription> matchingSubscriptions = sut.matchWithoutQosSharpening(asTopic("/topic"));
        assertThat(matchingSubscriptions).isEmpty();
    }

    /*
     * Test for Issue #49
     */
    @Test
    public void duplicatedSubscriptionsWithDifferentQos() {
        Subscription client2Sub = new Subscription("client2", asTopic("client/test/b"), MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        this.sut.add(new Subscription("client2", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE)));
        Subscription client1SubQoS0 = new Subscription("client1", asTopic("client/test/b"), MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));
        this.sut.add(new Subscription("client1", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE)));

        Subscription client1SubQoS2 = new Subscription("client1", asTopic("client/test/b"), MqttSubscriptionOption.onlyFromQos(MqttQoS.EXACTLY_ONCE));
        this.sut.add(new Subscription("client1", asTopic("client/test/b"), asOption(MqttQoS.EXACTLY_ONCE)));

        // Verify
        List<Subscription> subscriptions = this.sut.matchQosSharpening(asTopic("client/test/b"));
        assertThat(subscriptions).contains(client1SubQoS2);
        assertThat(subscriptions).contains(client2Sub);

        final Optional<Subscription> matchingClient1Sub = subscriptions
            .stream()
            .filter(s -> s.equals(client1SubQoS0))
            .findFirst();
        assertTrue(matchingClient1Sub.isPresent());
        Subscription client1Sub = matchingClient1Sub.get();

        assertThat(client1SubQoS0.getOption().qos()).isNotEqualTo(client1Sub.getOption().qos());

        // client1SubQoS2 should override client1SubQoS0
        assertThat(client1Sub.getOption().qos()).isEqualTo(client1SubQoS2.getOption().qos());
    }

    @Test
    public void givenSubscriptionWithSubscriptionIdWhenNewSubscriptionIsProcessedThenSubscriptionIdIsUpdated() {
        // subscribe a client on topic with subscription identifier
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(1)));

        // verify it contains the subscription identifier
        final List<Subscription> matchingSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));
        verifySubscriptionIdentifierIsPresent(matchingSubscriptions, new SubscriptionIdentifier(1));

        // update the subscription of same clientId on same topic filter but with different subscription identifier
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(123)));

        // verify the subscription identifier is updated
        final List<Subscription> reloadedSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));
        verifySubscriptionIdentifierIsPresent(reloadedSubscriptions, new SubscriptionIdentifier(123));
    }

    @Test
    public void givenOverlappingSubscriptionsWithIdentifiersWhenMatchedThenTheSelectedCarriesAllTheIdentifiers() {
        sut.add(new Subscription("client", asTopic("client/+/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(1)));
        sut.add(new Subscription("client", asTopic("client/#"), asOption(MqttQoS.AT_LEAST_ONCE), new SubscriptionIdentifier(2)));
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE)));

        final List<Subscription> matchingSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));

        // MQTT-3.3.4-4 one copy, with the identifiers of all the matching subscriptions
        assertEquals(1, matchingSubscriptions.size());
        assertThat(matchingSubscriptions.get(0).getSubscriptionIdentifiers())
            .containsExactlyInAnyOrder(new SubscriptionIdentifier(1), new SubscriptionIdentifier(2));
    }

    @Test
    public void givenOverlappingSubscriptionsWithTheSameIdentifierWhenMatchedThenTheIdentifierIsCarriedForEach() {
        sut.add(new Subscription("client", asTopic("client/+/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(5)));
        sut.add(new Subscription("client", asTopic("client/#"), asOption(MqttQoS.AT_LEAST_ONCE), new SubscriptionIdentifier(5)));

        final List<Subscription> matchingSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));

        // MQTT-3.3.4-4 the identifiers of all the matching subscriptions: one for each, even when they are equal
        assertEquals(1, matchingSubscriptions.size());
        assertThat(matchingSubscriptions.get(0).getSubscriptionIdentifiers())
            .containsExactly(new SubscriptionIdentifier(5), new SubscriptionIdentifier(5));
    }

    @Test
    public void givenSelectedSubscriptionWithoutIdentifierWhenAnOverlappingOneHasItThenTheSelectedCarriesIt() {
        // the subscription with the higher QoS is selected, and it has no identifier
        sut.add(new Subscription("client", asTopic("client/#"), asOption(MqttQoS.AT_LEAST_ONCE)));
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(7)));

        final List<Subscription> matchingSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));

        assertEquals(1, matchingSubscriptions.size());
        assertEquals(MqttQoS.AT_LEAST_ONCE, matchingSubscriptions.get(0).getOption().qos());
        assertThat(matchingSubscriptions.get(0).getSubscriptionIdentifiers())
            .containsExactly(new SubscriptionIdentifier(7));
    }

    @Test
    public void givenOverlappingNoLocalSubscriptionWhenThePublisherMatchesThenItsIdentifierIsNotCarried() {
        sut.add(new Subscription("client", asTopic("a/#"), asOption(MqttQoS.AT_LEAST_ONCE), new SubscriptionIdentifier(1)));
        sut.add(new Subscription("client", asTopic("a/b"), noLocal(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(2)));

        final List<Subscription> ownMessage = sut.matchQosSharpening(asTopic("a/b"), "client");

        // MQTT-3.8.3-3 the No Local subscription doesn't match the client's own message
        assertEquals(1, ownMessage.size());
        assertThat(ownMessage.get(0).getSubscriptionIdentifiers()).containsExactly(new SubscriptionIdentifier(1));

        final List<Subscription> othersMessage = sut.matchQosSharpening(asTopic("a/b"), "another");
        assertEquals(1, othersMessage.size());
        assertThat(othersMessage.get(0).getSubscriptionIdentifiers())
            .containsExactlyInAnyOrder(new SubscriptionIdentifier(1), new SubscriptionIdentifier(2));
    }

    @Test
    public void givenNoLocalSubscriptionWithHigherQoSWhenThePublisherMatchesThenTheOverlappingOneIsSelected() {
        sut.add(new Subscription("client", asTopic("a/#"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(1)));
        sut.add(new Subscription("client", asTopic("a/b"), noLocal(MqttQoS.AT_LEAST_ONCE), new SubscriptionIdentifier(2)));

        final List<Subscription> ownMessage = sut.matchQosSharpening(asTopic("a/b"), "client");

        // the subscription without No Local still delivers the client's own message
        assertEquals(1, ownMessage.size());
        assertFalse(ownMessage.get(0).getOption().isNoLocal());
        assertEquals(MqttQoS.AT_MOST_ONCE, ownMessage.get(0).getOption().qos());
        assertThat(ownMessage.get(0).getSubscriptionIdentifiers()).containsExactly(new SubscriptionIdentifier(1));
    }

    @Test
    public void givenSharedAndNonSharedOverlappingSubscriptionsWhenMatchedThenEachCopyCarriesOnlyItsOwnIdentifiers() {
        sut.add(new Subscription("client", asTopic("client/+/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(1)));
        sut.add(new Subscription("client", asTopic("client/#"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(2)));
        sut.addShared(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE),
            new ShareName("share_temp"), new SubscriptionIdentifier(3)));

        final List<Subscription> matchingSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));

        // MQTT-3.3.4-5 the shared subscription has its own copy, which carries only its identifier
        assertEquals(2, matchingSubscriptions.size());
        for (Subscription matching : matchingSubscriptions) {
            if (matching.hasShareName()) {
                assertThat(matching.getSubscriptionIdentifiers()).containsExactly(new SubscriptionIdentifier(3));
            } else {
                assertThat(matching.getSubscriptionIdentifiers())
                    .containsExactlyInAnyOrder(new SubscriptionIdentifier(1), new SubscriptionIdentifier(2));
            }
        }
    }

    private static MqttSubscriptionOption noLocal(MqttQoS qos) {
        return new MqttSubscriptionOption(qos, true, false,
            MqttSubscriptionOption.RetainedHandlingPolicy.SEND_AT_SUBSCRIBE);
    }

    private static void verifySubscriptionIdentifierIsPresent(List<Subscription> matchingSubscriptions, SubscriptionIdentifier subscriptionIdentifier) {
        assertAll("subscription contains the subscription identifier",
            () -> assertEquals(1, matchingSubscriptions.size()),
            () -> assertTrue(matchingSubscriptions.iterator().next().hasSubscriptionIdentifier()),
            () -> assertEquals(subscriptionIdentifier, matchingSubscriptions.iterator().next().getSubscriptionIdentifier())
        );
    }

    @Test
    public void givenSubscriptionWithSubscriptionIdWhenNewSubscriptionWithoutSubscriptionIdIsProcessedThenSubscriptionIdIsWiped() {
        // subscribe a client on topic with subscription identifier
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE), new SubscriptionIdentifier(1)));

        // verify it contains the subscription identifier
        SubscriptionIdentifier expectedSubscriptionId = new SubscriptionIdentifier(1);
        verifySubscriptionIdentifierIsPresent(sut.matchQosSharpening(asTopic("client/test/b")), expectedSubscriptionId);

        // update the subscription of same clientId on same topic filter but removing subscription identifier
        sut.add(new Subscription("client", asTopic("client/test/b"), asOption(MqttQoS.AT_MOST_ONCE)));

        // verify the subscription identifier is removed
        final List<Subscription> reloadedSubscriptions = sut.matchQosSharpening(asTopic("client/test/b"));
        assertAll("subscription doesn't contain subscription identifier",
            () -> assertEquals(1, reloadedSubscriptions.size()),
            () -> assertFalse(reloadedSubscriptions.iterator().next().hasSubscriptionIdentifier())
        );
    }
    
    @Test
    public void testRecursionOnInsertion() {
        // 2*depth - 1 <= 8092 (default max MQTT message size) => depth <= 4046
        int depth = 40000;
        String deepTopic = String.join("/", Collections.nCopies(depth, "a"));

        Subscription sub = new Subscription(
            "attacker-client",
            Topic.asTopic(deepTopic),
            MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));

        assertFalse(sut.add(sub), "Add should log a warn and terminate with false"); // exercises CTrie.insert()/createPathRec()
    }

    @Test
    public void testRecursionOnMatching() {
        // 2*depth - 1 <= 8092 (default max MQTT message size) => depth <= 4046
        int depth = 8000;
        String deepTopic = String.join("/", Collections.nCopies(depth, "a"));

        Subscription sub = new Subscription(
            "attacker-client",
            Topic.asTopic(deepTopic),
            MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE));

        assertFalse(sut.add(sub), "Add should log a warn and terminate with false"); // exercises CTrie.insert()/createPathRec()

        sut.matchWithoutQosSharpening(Topic.asTopic(deepTopic)); // exercises CTrie.recursiveMatch()
        // -> throws StackOverflowError
    }
}

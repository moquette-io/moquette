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

package io.moquette.broker.security;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import io.moquette.broker.subscriptions.Topic;
import java.text.ParseException;
import static org.junit.jupiter.api.Assertions.*;

public class AuthorizationsCollectorTest {

    private static final Authorization RW_ANEMOMETER = new Authorization(new Topic("/weather/italy/anemometer"));
    private static final Authorization R_ANEMOMETER = new Authorization(
            new Topic("/weather/italy/anemometer"),
            Authorization.Permission.READ);
    private static final Authorization W_ANEMOMETER = new Authorization(
            new Topic("/weather/italy/anemometer"),
            Authorization.Permission.WRITE);

    private AuthorizationsCollector authorizator;

    @BeforeEach
    public void setUp() {
        authorizator = new AuthorizationsCollector();
    }

    @Test
    public void testParseAuthLineValid() throws ParseException {
        Authorization authorization = authorizator.parseAuthLine("topic /weather/italy/anemometer");

        // Verify
        assertEquals(RW_ANEMOMETER, authorization);
    }

    @Test
    public void testParseAuthLineValid_read() throws ParseException {
        Authorization authorization = authorizator.parseAuthLine("topic read /weather/italy/anemometer");

        // Verify
        assertEquals(R_ANEMOMETER, authorization);
    }

    @Test
    public void testParseAuthLineValid_write() throws ParseException {
        Authorization authorization = authorizator.parseAuthLine("topic write /weather/italy/anemometer");

        // Verify
        assertEquals(W_ANEMOMETER, authorization);
    }

    @Test
    public void testParseAuthLineValid_readwrite() throws ParseException {
        Authorization authorization = authorizator.parseAuthLine("topic readwrite /weather/italy/anemometer");

        // Verify
        assertEquals(RW_ANEMOMETER, authorization);
    }

    @Test
    public void testParseAuthLineValid_topic_with_space() throws ParseException {
        Authorization expected = new Authorization(new Topic("/weather/eastern italy/anemometer"));
        Authorization authorization = authorizator.parseAuthLine("topic readwrite /weather/eastern italy/anemometer");

        // Verify
        assertEquals(expected, authorization);
    }

    @Test
    public void testParseAuthLineValid_invalid() {
        assertThrows(ParseException.class, () -> authorizator.parseAuthLine("topic faker /weather/italy/anemometer"));
    }

    @Test
    public void testCanWriteSimpleTopic() throws ParseException {
        authorizator.parse("topic write /sensors");

        // verify
        assertTrue(authorizator.canWrite(new Topic("/sensors"), "", ""));
    }

    @Test
    public void testCanReadSimpleTopic() throws ParseException {
        authorizator.parse("topic read /sensors");

        // verify
        assertTrue(authorizator.canRead(new Topic("/sensors"), "", ""));
    }

    @Test
    public void testCanReadWriteMixedSimpleTopic() throws ParseException {
        authorizator.parse("topic write /sensors");
        authorizator.parse("topic read /sensors/anemometer");

        // verify
        assertTrue(authorizator.canWrite(new Topic("/sensors"), "", ""));
        assertFalse(authorizator.canRead(new Topic("/sensors"), "", ""));
    }

    @Test
    public void testCanWriteMultiMatherTopic() throws ParseException {
        authorizator.parse("topic write /sensors/#");

        // verify
        assertTrue(authorizator.canWrite(new Topic("/sensors/anemometer/wind"), "", ""));
    }

    @Test
    public void testCanWriteSingleMatherTopic() throws ParseException {
        authorizator.parse("topic write /sensors/+");

        // verify
        assertTrue(authorizator.canWrite(new Topic("/sensors/anemometer"), "", ""));
    }

    @Test
    public void testCanWriteUserTopic() throws ParseException {
        authorizator.parse("user john");
        authorizator.parse("topic write /sensors");

        // verify
        assertTrue(authorizator.canWrite(new Topic("/sensors"), "john", ""));
        assertFalse(authorizator.canWrite(new Topic("/sensors"), "jack", ""));
    }

    @Test
    public void testPatternClientLineACL() throws ParseException {
        authorizator.parse("pattern read /weather/italy/%c");

        // Verify
        assertTrue(authorizator.canRead(new Topic("/weather/italy/anemometer1"), "", "anemometer1"));
    }

    @Test
    public void testPatternClientAndUserLineACL() throws ParseException {
        authorizator.parse("pattern read /weather/%u/%c");

        // Verify
        assertTrue(authorizator.canRead(new Topic("/weather/italy/anemometer1"), "italy", "anemometer1"));
    }

    @Test
    public void givenPatternACLWhichAcceptsClientIDPlaceholderWhenProvidedClientIDContainsWildcardThenMustNotBeMatched() throws ParseException {
        // Per-tenant isolation: each client may only touch /weather/italy/<its-clientId>.
        authorizator.parse("pattern read /weather/italy/%c");
        authorizator.parse("pattern write /weather/italy/%c");

        // Control: a legitimate client reaches only its own topic.
        assertTrue(authorizator.canRead(new Topic("/weather/italy/anemometer1"), "", "anemometer1"));

        // A client that connects with a wildcard client id must NOT read/write another client's topic:
        // '+' would substitute the rule to /weather/italy/+ and '#' to /weather/italy/#.
        assertFalse(authorizator.canRead(new Topic("/weather/italy/victim"), "", "+"));
        assertFalse(authorizator.canRead(new Topic("/weather/italy/victim"), "", "#"));
        assertFalse(authorizator.canWrite(new Topic("/weather/italy/victim"), "", "+"));
        assertFalse(authorizator.canWrite(new Topic("/weather/italy/victim"), "", "#"));
    }

    @Test
    public void givenPatternACLWhichAcceptsUsernamePlaceholderWhenProvidedUsernameContainsWildcardThenMustNotBeMatched() throws ParseException {
        authorizator.parse("pattern read /weather/%u/data");
        // Control.
        assertTrue(authorizator.canRead(new Topic("/weather/italy/data"), "italy", ""));
        // A wildcard username must not broaden the grant to another tenant's data.
        assertFalse(authorizator.canRead(new Topic("/weather/victim/data"), "+", ""));
    }

    @Test
    public void givenPatternACLWhichAcceptsClientIDPlaceholderWhenProvidedClientIDContainsMultilevelWildcardThenDoesntThrowError() throws ParseException {
        // A '#' client id substituted into /weather/italy/%c/# yields the invalid filter
        // /weather/italy/#/#, which previously produced a Topic with no tokens and threw a
        // NullPointerException in Topic.match(). It must now be handled cleanly (denied, no throw).
        authorizator.parse("pattern read /weather/italy/%c/#");
        assertDoesNotThrow(() -> authorizator.canRead(new Topic("/weather/italy/victim/inner"), "", "#"));
        assertFalse(authorizator.canRead(new Topic("/weather/italy/victim/inner"), "", "#"));
    }

    @Test
    public void givenPatternACLWhenUsernameIsNullThenSubstitutesSafelyWithoutThrowing() throws ParseException {
        // An anonymous client presents a null username; substituting it into a pattern rule
        // previously reached String.replace() with a null, which NPEd and killed the session loop.
        authorizator.parse("pattern read /weather/italy/%c");
        authorizator.parse("pattern read /weather/%u/data");

        // A %c rule still grants for a null-username client (matched on the client id).
        assertTrue(authorizator.canRead(new Topic("/weather/italy/anemometer1"), null, "anemometer1"));
        // A %u rule cannot match a null username, but must fail closed instead of throwing.
        assertDoesNotThrow(() -> authorizator.canRead(new Topic("/weather/rome/data"), null, "anemometer1"));
        assertFalse(authorizator.canRead(new Topic("/weather/rome/data"), null, "anemometer1"));
    }

    @Test
    public void givenPatternACLWhenClientIDContainsTopicSeparatorThenMustNotBeMatched() throws ParseException {
        // GHSA-5cxq-4r6c-gpxq: with "dev/%c/#" and client id "victim01/x" the filter becomes
        // "dev/victim01/x/#", which also matches dev/victim01/x inside tenant victim01's subtree.
        authorizator.parse("pattern readwrite dev/%c/#");

        // Control: a legitimate client reaches only its own subtree.
        assertTrue(authorizator.canRead(new Topic("dev/mallory-5/x"), "mallory", "mallory-5"));
        assertTrue(authorizator.canWrite(new Topic("dev/mallory-5/x"), "mallory", "mallory-5"));
        assertFalse(authorizator.canRead(new Topic("dev/victim01/x"), "mallory", "mallory-5"));

        // Bypass attempt with a '/' in the client id.
        assertFalse(authorizator.canRead(new Topic("dev/victim01/x"), "mallory", "victim01/x"));
        assertFalse(authorizator.canWrite(new Topic("dev/victim01/x"), "mallory", "victim01/x"));
        assertFalse(authorizator.canRead(new Topic("dev/victim01/x/y"), "mallory", "victim01/x"));
        assertFalse(authorizator.canWrite(new Topic("dev/victim01/x/y"), "mallory", "victim01/x"));
    }

    @Test
    public void givenPatternACLWhenUsernameContainsTopicSeparatorThenMustNotBeMatched() throws ParseException {
        authorizator.parse("pattern readwrite own/%u/#");

        // Control.
        assertTrue(authorizator.canRead(new Topic("own/mallory/x"), "mallory", "c1"));
        assertTrue(authorizator.canWrite(new Topic("own/mallory/x"), "mallory", "c1"));

        // Bypass attempt with a '/' in the username.
        assertFalse(authorizator.canRead(new Topic("own/victim02/x"), "victim02/x", "c1"));
        assertFalse(authorizator.canWrite(new Topic("own/victim02/x"), "victim02/x", "c1"));
    }

    @Test
    public void givenTopicLineAfterPatternLineThenItIsInTheGlobalBucketNotThePatternOne() throws ParseException {
        // GHSA-h8qv-g97g-q8qc: there is no way to go back to the global scope after a "user" or "pattern" line,
        // so a "topic" line following a "pattern" line is expected to be a global rule, not a pattern one.
        authorizator.parse("pattern read /weather/italy/%c");
        authorizator.parse("topic read /weather/windspeed");

        // Control: the pattern rule is substituted with the client id.
        assertTrue(authorizator.canRead(new Topic("/weather/italy/c1"), "bob", "c1"));
        assertFalse(authorizator.canRead(new Topic("/weather/italy/c2"), "bob", "c1"));

        // Global rules apply to every identity, pattern rules are skipped for identities containing wildcards.
        assertTrue(authorizator.canRead(new Topic("/weather/windspeed"), "bob", "c1"));
        assertTrue(authorizator.canRead(new Topic("/weather/windspeed"), "bob", "+"));
    }

    @Test
    public void givenReadACLOnSingleLevelWildcardWhenSubscribingToMultiLevelWildcardThenIsDenied() throws ParseException {
        // GHSA-gcfq-2h78-7hfj: a rule "sensor/+" must not let a client subscribe to "sensor/#" or "sensor/+/#",
        // which would also match topics deeper than the ones granted.
        authorizator.parse("topic read sensor/+");

        // Controls: what the rule grants must still be allowed.
        assertTrue(authorizator.canRead(new Topic("sensor/+"), "alice", "c1"));
        assertTrue(authorizator.canRead(new Topic("sensor/temp"), "alice", "c1"));

        // Deeper topics are not granted.
        assertFalse(authorizator.canRead(new Topic("sensor/beta/telemetry"), "alice", "c1"));

        // Multi-level wildcards cover more than the rule.
        assertFalse(authorizator.canRead(new Topic("sensor/#"), "alice", "c1"));
        assertFalse(authorizator.canRead(new Topic("sensor/+/#"), "alice", "c1"));
        assertFalse(authorizator.canRead(new Topic("#"), "alice", "c1"));
    }

    @Test
    public void givenReadACLOnMultiLevelWildcardWhenSubscribingToMultiLevelWildcardThenIsGranted() throws ParseException {
        authorizator.parse("topic read sensor/#");

        assertTrue(authorizator.canRead(new Topic("sensor/#"), "alice", "c1"));
        assertTrue(authorizator.canRead(new Topic("sensor/+/#"), "alice", "c1"));
        assertTrue(authorizator.canRead(new Topic("sensor/beta/telemetry"), "alice", "c1"));
        assertFalse(authorizator.canRead(new Topic("#"), "alice", "c1"));
    }
}

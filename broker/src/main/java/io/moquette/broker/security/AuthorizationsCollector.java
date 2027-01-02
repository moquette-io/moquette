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

import io.moquette.broker.subscriptions.Token;
import io.moquette.broker.subscriptions.Topic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.ParseException;
import java.util.*;

/**
 * Used by the ACLFileParser to push all authorizations it finds. ACLAuthorizator uses it in read
 * mode to check if topics matches the ACLs.
 *
 * Not thread safe.
 */
public class AuthorizationsCollector implements IAuthorizatorPolicy {

    private static final Logger LOG = LoggerFactory.getLogger(AuthorizationsCollector.class);

    private List<Authorization> m_globalAuthorizations = new ArrayList<>();
    private List<Authorization> m_patternAuthorizations = new ArrayList<>();
    private Map<String, List<Authorization>> m_userAuthorizations = new HashMap<>();
    private boolean m_parsingUsersSpecificSection;
    private String m_currentUser = "";
    private boolean containsUserSection = false;

    static AuthorizationsCollector emptyImmutableCollector() {
        AuthorizationsCollector coll = new AuthorizationsCollector();
        coll.m_globalAuthorizations = Collections.emptyList();
        coll.m_patternAuthorizations = Collections.emptyList();
        coll.m_userAuthorizations = Collections.emptyMap();
        return coll;
    }

    void parse(String line) throws ParseException {
        Authorization acl = parseAuthLine(line);
        if (acl == null) {
            // skip it's a user
            return;
        }
        if (isPatternLine(line)) {
            m_patternAuthorizations.add(acl);
        } else if (m_parsingUsersSpecificSection) {
            m_userAuthorizations.putIfAbsent(m_currentUser, new ArrayList<>());
            m_userAuthorizations.get(m_currentUser).add(acl);
        } else {
            m_globalAuthorizations.add(acl);
        }
    }

    private static boolean isPatternLine(String line) {
        return line.split("\\s+")[0].equalsIgnoreCase("pattern");
    }

    protected Authorization parseAuthLine(String line) throws ParseException {
        String[] tokens = line.split("\\s+");
        String keyword = tokens[0].toLowerCase();
        switch (keyword) {
            case "topic":
                return createAuthorization(line, tokens);
            case "user":
                containsUserSection = true;
                m_parsingUsersSpecificSection = true;
                m_currentUser = tokens[1];
                return null;
            case "pattern":
                m_parsingUsersSpecificSection = false;
                // a pattern line ends the user section: following topic lines are global rules
                m_currentUser = "";
                return createAuthorization(line, tokens);
            default:
                throw new ParseException(String.format("invalid line definition found %s", line), 1);
        }
    }

    private Authorization createAuthorization(String line, String[] tokens) throws ParseException {
        if (tokens.length > 2) {
            // if the tokenized lines has 3 token the second must be the permission
            try {
                Authorization.Permission permission = Authorization.Permission.valueOf(tokens[1].toUpperCase());
                // bring topic with all original spacing
                Topic topic = new Topic(line.substring(line.indexOf(tokens[2])));

                return new Authorization(topic, permission);
            } catch (IllegalArgumentException iaex) {
                throw new ParseException("invalid permission token", 1);
            }
        }
        Topic topic = new Topic(tokens[1]);
        return new Authorization(topic);
    }

    @Override
    public boolean canWrite(Topic topic, String user, String client) {
        return canDoOperation(topic, Authorization.Permission.WRITE, user, client);
    }

    @Override
    public boolean canRead(Topic topic, String user, String client) {
        return canDoOperation(topic, Authorization.Permission.READ, user, client);
    }

    private boolean canDoOperation(Topic topic, Authorization.Permission permission, String username, String client) {
        if (matchACL(m_globalAuthorizations, topic, permission)) {
            return true;
        }

        // A pattern rule (e.g. "pattern read sensor/%c/#") is substituted with the client id / username
        // and the result is used as the FILTER side of topic.match(). An identity carrying the MQTT
        // wildcards '+' or '#', or the level separator '/', can't be safely substituted: it broadens the filter to topics the operator
        // never intended (client id "+" turns "sensor/%c/#" into "sensor/+/#", granting cross-tenant
        // access), and a "#" identity yields an invalid filter that threw an NPE in Topic.match(). Fail
        // closed for such identities: skip the pattern branch and warn.
        if (isNotEmpty(client) || isNotEmpty(username)) {
            if (hasUnsafeIdentityChar(client) || hasUnsafeIdentityChar(username)) {
                LOG.warn("Skipping pattern ACL matching: the client id or username contains MQTT topic " +
                    "wildcards ('+' or '#') or the level separator ('/') and can't be safely substituted into a pattern filter " +
                    "(client: {}, username: {})", client, username);
            } else {
                // A missing identity (an anonymous client has a null username) must not reach
                // String.replace(), which NPEs on a null replacement; treat it as empty so the
                // substituted filter simply does not match.
                final String clientValue = client == null ? "" : client;
                final String usernameValue = username == null ? "" : username;
                for (Authorization auth : m_patternAuthorizations) {
                    Topic substitutedTopic = new Topic(auth.topic.toString().replace("%c", clientValue).replace("%u", usernameValue));
                    if (auth.grant(permission)) {
                        if (ruleCovers(substitutedTopic, topic)) {
                            return true;
                        }
                    }
                }
            }
        }

        if (isNotEmpty(username)) {
            if (m_userAuthorizations.containsKey(username)) {
                List<Authorization> auths = m_userAuthorizations.get(username);
                if (matchACL(auths, topic, permission)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean matchACL(List<Authorization> auths, Topic topic, Authorization.Permission permission) {
        for (Authorization auth : auths) {
            if (auth.grant(permission)) {
                if (ruleCovers(auth.topic, topic)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * True if every topic matched by the requested topic/filter is also matched by the ACL rule.
     * The rule's wildcards are applied to the request, never the other way round: a '+' in the rule covers a single
     * concrete or '+' level of the request but never a '#', and a '#' in the request needs a '#' in the rule.
     */
    private static boolean ruleCovers(Topic ruleTopicFilter, Topic requestedTopicFilter) {
        final List<Token> ruleTokens = ruleTopicFilter.getTokens();
        final List<Token> requestTokens = requestedTopicFilter.getTokens();
        for (int i = 0; i < ruleTokens.size(); i++) {
            final Token ruleToken = ruleTokens.get(i);
            // rules token has a # (and must be last) token, so could short circuit the verification
            if (Token.MULTI.equals(ruleToken)) {
                return true;
            }
            if (i >= requestTokens.size()) {
                return false;
            }
            final Token requestToken = requestTokens.get(i);
            if (Token.SINGLE.equals(ruleToken)) {
                if (Token.MULTI.equals(requestToken)) {
                    // this is an invalid case the + token rule can't match
                    // a # token on requested filter
                    return false;
                }
            } else if (!ruleToken.equals(requestToken)) {
                return false;
            }
        }
        return ruleTokens.size() == requestTokens.size();
    }

    private boolean isNotEmpty(String client) {
        return client != null && !client.isEmpty();
    }

    // True if the identity contains an MQTT topic wildcard ('+' or '#') or the topic level separator ('/'),
    // which must never be substituted into a pattern ACL rule that is subsequently wildcard-matched.
    private static boolean hasUnsafeIdentityChar(String identity) {
        return identity != null && (identity.indexOf('+') >= 0 || identity.indexOf('#') >= 0 || identity.indexOf('/') >= 0);
    }

    public boolean isEmpty() {
        return m_globalAuthorizations.isEmpty();
    }
    
    public boolean containsUserSection() { 
        return containsUserSection;
    }
}

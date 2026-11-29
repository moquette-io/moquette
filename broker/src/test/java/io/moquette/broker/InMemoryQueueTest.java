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

import io.moquette.BrokerConstants;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class InMemoryQueueTest {

    @Test
    public void givenAnEmptyQueueWhenDequeuedThenItsCapacityDoesNotGrow() {
        final InMemoryQueue sut = new InMemoryQueue();
        for (int i = 0; i < 3; i++) {
            assertNull(sut.dequeue(), "Nothing to dequeue from an empty queue");
        }

        for (int i = 0; i < BrokerConstants.MAX_ELEMENT_IN_QUEUE; i++) {
            sut.enqueue(new SessionRegistry.PubRelMarker());
        }
        assertThrows(IllegalStateException.class, () -> sut.enqueue(new SessionRegistry.PubRelMarker()),
            "The capacity must stay " + BrokerConstants.MAX_ELEMENT_IN_QUEUE);
    }
}

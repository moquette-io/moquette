package io.moquette.broker;

import io.moquette.BrokerConstants;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class MemoryQueueRepository implements IQueueRepository {

    private Map<String, SessionMessageQueue<SessionRegistry.EnqueuedMessage>> queues = new HashMap<>();
    private final int capacity;

    public MemoryQueueRepository() {
        this(BrokerConstants.MAX_ELEMENT_IN_QUEUE);
    }

    public MemoryQueueRepository(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public Set<String> listQueueNames() {
        return Collections.unmodifiableSet(queues.keySet());
    }

    @Override
    public boolean containsQueue(String queueName) {
        return queues.containsKey(queueName);
    }

    @Override
    public SessionMessageQueue<SessionRegistry.EnqueuedMessage> getOrCreateQueue(String clientId) {
        if (containsQueue(clientId)) {
            return queues.get(clientId);
        }

        SessionMessageQueue<SessionRegistry.EnqueuedMessage> queue = new InMemoryQueue(this, clientId, capacity);
        queues.put(clientId, queue);
        return queue;
    }

    @Override
    public void close() {
        queues.clear();
    }

    void dropQueue(String queueName) {
        queues.remove(queueName);
    }
}

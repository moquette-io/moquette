package io.moquette.broker;

import java.util.Set;

public interface IQueueRepository {

    /**
     * @return an unmodifiable set of queue names present in the repository.
     * */
    Set<String> listQueueNames();

    boolean containsQueue(String clientId);

    SessionMessageQueue<SessionRegistry.EnqueuedMessage> getOrCreateQueue(String clientId);

    void close();
}

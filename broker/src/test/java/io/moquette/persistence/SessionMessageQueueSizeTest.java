package io.moquette.persistence;

import io.moquette.broker.IQueueRepository;
import io.moquette.broker.MemoryQueueRepository;
import io.moquette.broker.Server;
import io.moquette.broker.SessionMessageQueue;
import io.moquette.broker.SessionRegistry.EnqueuedMessage;
import io.moquette.broker.SessionRegistry.PubRelMarker;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.broker.unsafequeues.QueueException;
import org.h2.mvstore.MVStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Properties;

import static io.moquette.BrokerConstants.DISABLED_PORT_BIND;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionMessageQueueSizeTest {

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "abc", "2147483648"})
    void rejectsInvalidLimitsBeforeStartup(String value) {
        IConfig config = new MemoryConfig(new Properties());
        config.setProperty(IConfig.PORT_PROPERTY_NAME, DISABLED_PORT_BIND);
        config.setProperty(IConfig.PERSISTENCE_ENABLED_PROPERTY_NAME, "false");
        config.setProperty(IConfig.ENABLE_TELEMETRY_NAME, "false");
        config.setProperty(IConfig.SESSION_MESSAGE_QUEUE_SIZE, value);

        Server server = new Server();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> {
            server.startServer(config);
            server.stopServer();
        });
        assertTrue(error.getMessage().contains("session_message_queue_size"));
    }

    @Test
    void memoryQueueLimitsAreIndependent() {
        MemoryQueueRepository defaults = new MemoryQueueRepository();
        MemoryQueueRepository small = new MemoryQueueRepository(1);
        MemoryQueueRepository large = new MemoryQueueRepository(50);
        assertCapacity(defaults, 32);
        assertCapacity(small, 1);
        assertCapacity(large, 50);
    }

    @Test
    void h2QueuesRespectTheConfiguredLimit() {
        try (MVStore store = new MVStore.Builder().open()) {
            assertCapacity(new H2QueueRepository(store), 32);
            assertCapacity(new H2QueueRepository(store, 50), 50);
        }
    }

    @Test
    void segmentedQueuesRespectTheConfiguredLimit(@TempDir Path directory, @TempDir Path other) throws QueueException {
        SegmentQueueRepository defaults = new SegmentQueueRepository(directory, 5000, 1000);
        SegmentQueueRepository configured = new SegmentQueueRepository(other, 5000, 1000, 50);
        try {
            assertCapacity(defaults, 32);
            assertCapacity(configured, 50);
        } finally {
            defaults.close();
            configured.close();
        }
    }

    private static void assertCapacity(IQueueRepository repository, int capacity) {
        SessionMessageQueue<EnqueuedMessage> queue = repository.getOrCreateQueue("client");
        for (int i = 0; i < capacity; i++) {
            queue.enqueue(new PubRelMarker());
        }

        IllegalStateException full = assertThrows(IllegalStateException.class, () -> queue.enqueue(new PubRelMarker()));
        assertEquals("Queue capacity of " + capacity + " has been reached", full.getMessage());
        assertNotNull(queue.dequeue());
        queue.enqueue(new PubRelMarker());
        assertThrows(IllegalStateException.class, () -> queue.enqueue(new PubRelMarker()));
        queue.closeAndPurge();
    }
}

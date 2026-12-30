package io.moquette.broker.unsafequeues;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.moquette.BrokerConstants;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static io.moquette.broker.unsafequeues.Queue.LENGTH_HEADER_SIZE;
import static io.moquette.broker.unsafequeues.QueueTest.generatePayload;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueuePoolTest {

    private static final Logger LOG = LoggerFactory.getLogger(QueuePoolTest.class);

    private static final int PAGE_SIZE = BrokerConstants.DEFAULT_SEGMENTED_QUEUE_PAGE_SIZE;
    private static final int SEGMENT_SIZE = BrokerConstants.DEFAULT_SEGMENTED_QUEUE_SEGMENT_SIZE;

    @TempDir
    Path tempQueueFolder;

    @Test
    public void checkpointFileContainsCorrectReferences() throws QueueException, IOException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final Queue queue = queuePool.getOrCreate("test");
        queue.enqueue((ByteBuffer)ByteBuffer.wrap("AAAA".getBytes(StandardCharsets.UTF_8)));
        queue.force();
        queuePool.close();

        // verify
        final Path checkpointPath = tempQueueFolder.resolve("checkpoint.properties");
        final File checkpointFile = checkpointPath.toFile();
        assertTrue(checkpointFile.exists(), "Checkpoint file must be created");

        final Properties checkpoint = loadCheckpoint(checkpointPath);
        final int lastPage = Integer.parseInt(checkpoint.get("segments.last_page").toString());
        assertEquals(0, lastPage);
        final int lastSegment = Integer.parseInt(checkpoint.get("segments.last_segment").toString());
        assertEquals(1, lastSegment);

        assertEquals("test", checkpoint.get("queues.0.name"), "Queue name must match");
    }

    @Test
    public void checkpointKeepsAllTheQueuesWhenPoolHasMoreThanOne() throws QueueException, IOException {
        final String[] queueNames = {"client_1", "client_2", "client_3"};
        final Set<String> queueNamesSet = new HashSet<>(Arrays.asList(queueNames));

        QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        createAndFillQueues(queueNames, queuePool);
        queuePool.close();

        // verify the checkpoint contains one entry for each queue, without overwriting the previous ones
        final Properties checkpoint = loadCheckpoint(tempQueueFolder.resolve("checkpoint.properties"));
        final Set<String> namesInCheckpoint = new HashSet<>();
        for (int i = 0; i < queueNames.length; i++) {
            assertTrue(checkpoint.containsKey("queues." + i + ".name"), "Checkpoint must contain queues." + i + ".name");
            namesInCheckpoint.add(checkpoint.getProperty("queues." + i + ".name"));
        }
        assertEquals(queueNamesSet, namesInCheckpoint, "Checkpoint must list all the queues");

        // reload and verify that every queue is back with its content
        queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        assertEquals(queueNamesSet, queuePool.queueNames(), "All queues must be reloaded");
        for (String name : queueNames) {
            final Queue queue = queuePool.getOrCreate(name);
            final Optional<ByteBuffer> payload = queue.dequeue();
            assertTrue(payload.isPresent(), "Queue " + name + " must still contain its message");
            verifyPayload("payload of " + name, payload.get());
        }
        queuePool.close();
    }

    private static void verifyPayload(String expectedPayload, ByteBuffer payload) {
        final byte[] bytes = new byte[payload.remaining()];
        payload.get(bytes);
        assertEquals(expectedPayload, new String(bytes, StandardCharsets.UTF_8));
    }

    private static void createAndFillQueues(String[] queueNames, QueuePool queuePool) throws QueueException {
        for (String name : queueNames) {
            final Queue queue = queuePool.getOrCreate(name);
            queue.enqueue(ByteBuffer.wrap(("payload of " + name).getBytes(StandardCharsets.UTF_8)));
        }
    }

    private Properties loadCheckpoint(Path checkpointPath) throws IOException {
        final FileReader fileReader;
        fileReader = new FileReader(checkpointPath.toFile());
        final Properties checkpointProps = new Properties();
        checkpointProps.load(fileReader);
        return checkpointProps;
    }

    @Test
    public void reloadQueuePoolAndCheckRestartFromWhereItLeft() throws QueueException, IOException {
        QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        Queue queue = queuePool.getOrCreate("test");
        queue.enqueue(ByteBuffer.wrap("AAAA".getBytes(StandardCharsets.UTF_8)));
        queue.force();
        queuePool.close();

        // reload
        queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        queue = queuePool.getOrCreate("test");
        queue.enqueue(ByteBuffer.wrap("BBBB".getBytes(StandardCharsets.UTF_8)));
        queue.force();
        queuePool.close();

        // verify
        final Path checkpointPath = tempQueueFolder.resolve("checkpoint.properties");
        final File checkpointFile = checkpointPath.toFile();
        assertTrue(checkpointFile.exists(), "Checkpoint file must be created");

        final Properties checkpoint = loadCheckpoint(checkpointPath);
        final int lastPage = Integer.parseInt(checkpoint.get("segments.last_page").toString());
        assertEquals(0, lastPage);
        final int lastSegment = Integer.parseInt(checkpoint.get("segments.last_segment").toString());
        assertEquals(1, lastSegment);

        assertEquals("test", checkpoint.get("queues.0.name"), "Queue name must match");
        assertEquals("15", checkpoint.get("queues.0.head_offset"), "Queue head must be 16 bytes over the start");
    }

    @Test
    public void reloadQueuePoolWithManyQueuesAndCheckEveryQueueKeepsItsContent() throws QueueException {
        QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final String[] names = {"first", "second", "third"};
        for (String name : names) {
            final Queue queue = queuePool.getOrCreate(name);
            queue.enqueue(ByteBuffer.wrap(name.getBytes(StandardCharsets.UTF_8)));
            queue.force();
        }
        queuePool.close();

        // reload
        queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);

        // verify
        assertEquals(new HashSet<>(Arrays.asList(names)), queuePool.queueNames(),
            "Every queue must be listed in the checkpoint");
        for (String name : names) {
            final Optional<ByteBuffer> payload = queuePool.getOrCreate(name).dequeue();
            assertTrue(payload.isPresent(), "Queue " + name + " must keep its content");
            assertEquals(name, StandardCharsets.UTF_8.decode(payload.get()).toString());
        }
        queuePool.close();
    }

    @Test
    public void reloadQueuePoolWithAQueueThatConsumedAllItsSegments() throws QueueException {
        QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        // a message that fills its segment exactly: reading it consumes the queue's only segment
        final Queue drained = queuePool.getOrCreate("drained");
        final byte[] fillsTheSegment = new byte[SEGMENT_SIZE - LENGTH_HEADER_SIZE];
        Arrays.fill(fillsTheSegment, (byte) 'a');
        drained.enqueue(ByteBuffer.wrap(fillsTheSegment));
        drained.force();
        assertTrue(drained.dequeue().isPresent());
        final Queue other = queuePool.getOrCreate("other");
        other.enqueue(ByteBuffer.wrap("other".getBytes(StandardCharsets.UTF_8)));
        other.force();
        queuePool.close();

        // reload
        queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);

        // verify
        assertEquals(new HashSet<>(Arrays.asList("drained", "other")), queuePool.queueNames(),
            "A queue without segments must be reloaded too, empty");
        final Optional<ByteBuffer> otherPayload = queuePool.getOrCreate("other").dequeue();
        assertTrue(otherPayload.isPresent(), "The other queue must keep its content");
        assertEquals("other", StandardCharsets.UTF_8.decode(otherPayload.get()).toString());
        final Queue reloaded = queuePool.getOrCreate("drained");
        assertFalse(reloaded.dequeue().isPresent(), "The drained queue must be empty");
        reloaded.enqueue(ByteBuffer.wrap("again".getBytes(StandardCharsets.UTF_8)));
        reloaded.force();
        assertEquals("again", StandardCharsets.UTF_8.decode(reloaded.dequeue().get()).toString());
        queuePool.close();
    }

    private TreeSet<QueuePool.SegmentRef> asTreeSet(QueuePool.SegmentRef... segments) {
        final TreeSet<QueuePool.SegmentRef> usedSegments = new TreeSet<>();
        usedSegments.addAll(Arrays.asList(segments));
        return usedSegments;
    }

    @Test
    public void checkRecreateHolesAtTheStartOfThePage() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef middleSegment = new QueuePool.SegmentRef(0, SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(middleSegment));

        // Verify
        assertEquals(1, holes.size(), "Only the preceding segment should be created");
        QueuePool.SegmentRef singleHole = holes.get(0);
        assertEquals(0, singleHole.pageId);
        assertEquals(0, singleHole.offset);
    }

    @Test
    public void checkRecreateHolesAtTheStartOfThePageWith2OccupiedContiguousSegments() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef firstSegment = new QueuePool.SegmentRef(0, SEGMENT_SIZE);
        final QueuePool.SegmentRef secondSegment = new QueuePool.SegmentRef(0, 2 * SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(firstSegment, secondSegment));

        // Verify
        assertEquals(1, holes.size(), "Only the preceding segment should be created");
        QueuePool.SegmentRef singleHole = holes.get(0);
        assertEquals(0, singleHole.pageId);
        assertEquals(0, singleHole.offset);
    }

    @Test
    public void checkRecreateHolesBeforeSecondPage() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef middleSegment = new QueuePool.SegmentRef(1, SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(middleSegment));

        // Verify
        final int expectedHolesCount = (int) (PAGE_SIZE / SEGMENT_SIZE) + 1;
        assertEquals(expectedHolesCount, holes.size(), "The previous empty page is full of holes");
        for (int i = 0; i < expectedHolesCount - 1; i++) {
            final QueuePool.SegmentRef hole = holes.get(i);
            assertEquals(0, hole.pageId);
            assertEquals(i * SEGMENT_SIZE, hole.offset);
        }
        QueuePool.SegmentRef singleHole = holes.get(expectedHolesCount - 1);
        assertEquals(1, singleHole.pageId);
        assertEquals(0, singleHole.offset);
    }

    @Test
    public void checkRecreateHolesBetweenUsedSegmentsOnSamePage() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef initialSegment = new QueuePool.SegmentRef(0, 0);
        final QueuePool.SegmentRef middleSegment = new QueuePool.SegmentRef(0, 3 * SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(initialSegment, middleSegment));

        // Verify
        assertEquals(2, holes.size());

        // first hole
        assertEquals(0, holes.get(0).pageId);
        assertEquals(SEGMENT_SIZE, holes.get(0).offset);
        // second hole
        assertEquals(0, holes.get(1).pageId);
        assertEquals(2 * SEGMENT_SIZE, holes.get(1).offset);
    }

    @Test
    public void checkRecreateHolesSpanningMultiplePages() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef initialSegment = new QueuePool.SegmentRef(0, 0);
        final QueuePool.SegmentRef middleSegment = new QueuePool.SegmentRef(2, 3 * SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(initialSegment, middleSegment));

        // Verify
        final int holesInEmptyPage = (PAGE_SIZE / SEGMENT_SIZE);
        final int holesInFirstPage = holesInEmptyPage - 1;
        final int holesInLastPage = 3;
        final int expectedHolesCount = holesInFirstPage + holesInEmptyPage + holesInLastPage;
        assertEquals(expectedHolesCount, holes.size());

        // first page hole
        int i = 0;
        int expectedOffset = SEGMENT_SIZE;
        for (; i < holesInFirstPage; i++) {
            final QueuePool.SegmentRef hole = holes.get(i);
            assertEquals(0, hole.pageId);
            assertEquals(expectedOffset, hole.offset);
            expectedOffset += SEGMENT_SIZE;
        }

        // central empty pages
        expectedOffset = 0;
        for (; i < holesInFirstPage + holesInEmptyPage; i++) {
            final QueuePool.SegmentRef hole = holes.get(i);
            assertEquals(1, hole.pageId);
            assertEquals(expectedOffset, hole.offset);
            expectedOffset += SEGMENT_SIZE;
        }

        // tail page hole
        expectedOffset = 0;
        for (; i < expectedHolesCount; i++) {
            final QueuePool.SegmentRef hole = holes.get(i);
            assertEquals(2, hole.pageId);
            assertEquals(expectedOffset, hole.offset);
            expectedOffset += SEGMENT_SIZE;
        }
    }

    @Test
    public void checkRecreateHolesWhenSegmentAreAdjacentAndSpanningMultiplePages() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef initialSegment = new QueuePool.SegmentRef(0, PAGE_SIZE - SEGMENT_SIZE);
        final QueuePool.SegmentRef adjacentSegment = new QueuePool.SegmentRef(1, 0);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(initialSegment, adjacentSegment));

        // Verify
        assertEquals((PAGE_SIZE - SEGMENT_SIZE) / SEGMENT_SIZE, holes.size());
    }

    @Test
    public void checkRecreateTwoHolesBetweenThreeUsedSegmentsOnSamePage() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef first = new QueuePool.SegmentRef(0, 0);
        final QueuePool.SegmentRef second = new QueuePool.SegmentRef(0, 2 * SEGMENT_SIZE);
        final QueuePool.SegmentRef third = new QueuePool.SegmentRef(0, 4 * SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(first, second, third));

        // Verify
        assertEquals(2, holes.size(), "Only the two segments between the used ones are holes");
        assertEquals(0, holes.get(0).pageId);
        assertEquals(SEGMENT_SIZE, holes.get(0).offset);
        assertEquals(0, holes.get(1).pageId);
        assertEquals(3 * SEGMENT_SIZE, holes.get(1).offset);
    }

    @Test
    public void checkRecreateTwoHolesBetweenThreeUsedSegmentsOnDifferentPages() throws QueueException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final QueuePool.SegmentRef first = new QueuePool.SegmentRef(0, 0);
        final QueuePool.SegmentRef second = new QueuePool.SegmentRef(1, SEGMENT_SIZE);
        final QueuePool.SegmentRef third = new QueuePool.SegmentRef(2, SEGMENT_SIZE);

        // Exercise
        final List<QueuePool.SegmentRef> holes = queuePool.recreateSegmentHoles(asTreeSet(first, second, third));

        // Verify
        final int segmentsInPage = PAGE_SIZE / SEGMENT_SIZE;
        // the rest of page 0, the start of page 1, the rest of page 1 after the second, the start of page 2
        assertEquals((segmentsInPage - 1) + 1 + (segmentsInPage - 2) + 1, holes.size());
        for (QueuePool.SegmentRef used : Arrays.asList(first, second, third)) {
            for (QueuePool.SegmentRef hole : holes) {
                assertFalse(hole.pageId == used.pageId && hole.offset == used.offset,
                    "A used segment can't be a hole: page " + used.pageId + " offset " + used.offset);
            }
        }
    }

    @Test
    public void reloadQueuePoolWithInterleavedQueuesDoesntHandOutTheirSegmentsAgain() throws QueueException {
        QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        // each message fills a segment, so the two queues take turns: A 0, B 1, A 2, B 3, A 4
        final Queue a = queuePool.getOrCreate("a");
        final Queue b = queuePool.getOrCreate("b");
        a.enqueue(ByteBuffer.wrap(segmentFullOf('1')));
        b.enqueue(ByteBuffer.wrap(segmentFullOf('B')));
        a.enqueue(ByteBuffer.wrap(segmentFullOf('2')));
        b.enqueue(ByteBuffer.wrap(segmentFullOf('C')));
        a.enqueue(ByteBuffer.wrap(segmentFullOf('3')));
        a.force();
        b.force();
        // A reads two: segments 0 and 2 are free, 1, 3 and 4 are used
        assertTrue(a.dequeue().isPresent());
        assertTrue(a.dequeue().isPresent());
        queuePool.close();

        // reload, then a new queue takes every free segment there is
        queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        final Queue other = queuePool.getOrCreate("other");
        for (int i = 0; i < 4; i++) {
            other.enqueue(ByteBuffer.wrap(segmentFullOf('x')));
        }
        other.force();

        // verify: what B and A queued before the restart is still there
        final Queue reloadedB = queuePool.getOrCreate("b");
        assertSegmentFullOf('B', reloadedB.dequeue());
        assertSegmentFullOf('C', reloadedB.dequeue());
        assertSegmentFullOf('3', queuePool.getOrCreate("a").dequeue());
        queuePool.close();
    }

    private static byte[] segmentFullOf(char c) {
        final byte[] fillsTheSegment = new byte[SEGMENT_SIZE - LENGTH_HEADER_SIZE];
        Arrays.fill(fillsTheSegment, (byte) c);
        return fillsTheSegment;
    }

    private static void assertSegmentFullOf(char expected, Optional<ByteBuffer> payload) {
        assertTrue(payload.isPresent(), "The queue must keep its content");
        final ByteBuffer content = payload.get();
        assertEquals(SEGMENT_SIZE - LENGTH_HEADER_SIZE, content.remaining(), "Content length");
        int others = 0;
        while (content.hasRemaining()) {
            if (content.get() != (byte) expected) {
                others++;
            }
        }
        assertEquals(0, others, "Bytes overwritten in the segment of '" + expected + "'");
    }

    @Test
    @Disabled
    public void verifySingleReaderSingleWriterOnSingleQueuePool_with_955157_size_packet() throws QueueException, ExecutionException, InterruptedException, TimeoutException {
        templateSingleReaderSingleWriterOnSingleQueuePool(955157);
    }

    @Test
    @Disabled
    public void verifySingleReaderSingleWriterOnSingleQueuePool_with_random_size_packet() throws QueueException, ExecutionException, InterruptedException, TimeoutException, NoSuchAlgorithmException {
        final int payloadSize = SecureRandom.getInstanceStrong().nextInt(SEGMENT_SIZE / 2 - LENGTH_HEADER_SIZE);
        templateSingleReaderSingleWriterOnSingleQueuePool(payloadSize);

    }

    private void templateSingleReaderSingleWriterOnSingleQueuePool(int payloadSize) throws QueueException, InterruptedException, ExecutionException, TimeoutException {
        final QueuePool queuePool = QueuePool.loadQueues(tempQueueFolder, PAGE_SIZE, SEGMENT_SIZE);
        Queue queue = queuePool.getOrCreate("single_writer_single_reader");
        ExecutorService pool = Executors.newCachedThreadPool();
        int messagesToSend = 1000;

        LOG.info("Payload size: " + payloadSize);
        ByteBuffer payload = ByteBuffer.wrap(generatePayload(payloadSize, (byte) 'a'));

        Future<?> senderFuture = pool.submit(createMessageSender(queue, payload, messagesToSend));
        Future<Integer> readerFuture = pool.submit(createMessageReader(queue, messagesToSend));

        senderFuture.get(60, TimeUnit.SECONDS);
        final int readBytes = readerFuture.get(60, TimeUnit.SECONDS);
        assertEquals(messagesToSend * payloadSize, readBytes);
    }

    private Runnable createMessageSender(Queue queue, ByteBuffer payload, int count) {
        return () -> {
            int payloadSize = payload.remaining();
            int sentBytes = 0;
            for (int i = 0; i < count; i++) {
                try {
                    ByteBuffer duplicate = payload.duplicate();
                    sentBytes += duplicate.remaining();
                    queue.enqueue(duplicate);
                } catch (QueueException e) {
                    throw new RuntimeException(e);
                }
            }
            LOG.debug("Finish to send data, " + count + " messages of size: " + payloadSize + " for a total of: " + sentBytes);
        };
    }

    private Callable<Integer> createMessageReader(Queue queue, int expectedMessages) {
        return () -> {
            try {
                int readBytes = 0;
                int receivedMessages = 0;
                do {
                    LOG.debug("receivedMessages {} ({} expected)", receivedMessages, expectedMessages);
                    Optional<ByteBuffer> readPayload = queue.dequeue();
                    if (readPayload.isPresent()) {
                        readBytes += readPayload.get().remaining();
                        receivedMessages++;
                    }
                } while (receivedMessages < expectedMessages);
                LOG.debug("Received messages: " + receivedMessages);
                return readBytes;
            } catch (QueueException e) {
                throw new RuntimeException(e);
            }
        };
    }

    int result = 0;

    @Test
    @Disabled
    public void testMultipleWritersSingleReader() throws QueueException, NoSuchAlgorithmException, ExecutionException, InterruptedException, TimeoutException {
        final int payloadSize = 152433/*SecureRandom.getInstanceStrong().nextInt(Segment.SIZE / 2 - LENGTH_HEADER_SIZE)*/;
        LOG.info("Payload size: " + payloadSize);
        final QueuePool queuePool = QueuePool.loadQueues(/*tempQueueFolder*/Paths.get("/tmp/test_dir/"), PAGE_SIZE, SEGMENT_SIZE);
        Queue queue = queuePool.getOrCreate("multiple_writers_single_reader");
        ExecutorService pool = Executors.newCachedThreadPool();
        int messagesToSend = 1000;

        ByteBuffer payloadA = ByteBuffer.wrap(generatePayload(payloadSize, (byte) 'a'));
        ByteBuffer payloadB = ByteBuffer.wrap(generatePayload(payloadSize, (byte) 'b'));

        final Thread threadWriterA = new Thread(createMessageSender(queue, payloadA, messagesToSend / 2));
        threadWriterA.setName("Writer-A");

        final Thread threadWriterB = new Thread(createMessageSender(queue, payloadB, messagesToSend / 2));
        threadWriterB.setName("Writer-B");

        final Thread threadReader = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    result = createMessageReader(queue, messagesToSend).call();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        });
        threadReader.setName("Reader");

        threadWriterA.start();
        threadWriterB.start();
        threadReader.start();
        threadWriterA.join(60_000);
        threadWriterB.join(60_000);
        threadReader.join(60_000);


//        Future<?> senderFutureA = pool.submit(createMessageSender(queue, payloadA, messagesToSend / 2));
//        Future<?> senderFutureB = pool.submit(createMessageSender(queue, payloadB, messagesToSend / 2));
//        Future<Integer> readerFuture = pool.submit(createMessageReader(queue, messagesToSend));

//        senderFutureA.get(60, TimeUnit.SECONDS);
//        senderFutureB.get(60, TimeUnit.SECONDS);
//        final int readBytes = readerFuture.get(60, TimeUnit.SECONDS);
        assertEquals(messagesToSend * payloadSize, result);
    }
}

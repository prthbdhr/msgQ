package test;

import main.controller.ConsumerController;
import main.controller.ProducerController;
import main.controller.TopicController;
import main.db.InMemoryDatabase;
import main.model.Message;
import main.model.Partition;
import main.service.MessageService;
import main.service.OffsetService;
import main.service.SubscriptionService;
import main.service.TopicService;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;

/** Plain Java tests with no dependencies. Exits with code 1 if any test fails. */
public class ConcurrencyTest {

    private static final int PUBLISHERS = 2;
    private static final int READERS = 2;
    private static final int MESSAGES_PER_PUBLISHER = 10_000;

    private final TopicController topics;
    private final ProducerController producer;
    private final ConsumerController consumer;

    private ConcurrencyTest() {
        InMemoryDatabase db = new InMemoryDatabase();
        SubscriptionService subscriptions = new SubscriptionService();
        MessageService messages = new MessageService(db, new OffsetService(), subscriptions);
        topics = new TopicController(new TopicService(db));
        producer = new ProducerController(messages);
        consumer = new ConsumerController(messages, subscriptions);
    }

    public static void main(String[] args) {
        boolean passed = run("read while publishing", () -> new ConcurrencyTest().readWhilePublishing());
        passed &= run("offset at or past the end", ConcurrencyTest::offsetAtOrPastEnd);
        passed &= run("recreated topic starts from zero", () -> new ConcurrencyTest().recreatedTopic());
        passed &= run("recreate topic while reading", () -> new ConcurrencyTest().recreateWhileReading());
        passed &= run("key with the lowest hash code", () -> new ConcurrencyTest().lowestHashCode());
        if (!passed) System.exit(1);
    }

    /** Every reader must get every message exactly once, with no exceptions. */
    private void readWhilePublishing() throws Exception {
        topics.createTopic("t", 3);
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        CountDownLatch publishing = new CountDownLatch(PUBLISHERS);
        List<Thread> threads = new ArrayList<>();
        List<List<String>> received = new ArrayList<>();

        for (int r = 0; r < READERS; r++) {
            String id = "consumer-" + r;
            List<String> mine = new ArrayList<>();
            received.add(mine);
            consumer.subscribe(id, "t");
            threads.add(new Thread(() -> {
                try {
                    while (publishing.getCount() > 0) mine.addAll(read(id));
                    mine.addAll(read(id));
                } catch (Throwable e) {
                    errors.add(e);
                }
            }));
        }
        for (int p = 0; p < PUBLISHERS; p++) {
            int id = p;
            threads.add(new Thread(() -> {
                try {
                    for (int i = 0; i < MESSAGES_PER_PUBLISHER; i++) {
                        producer.publish("t", "key-" + i % 10, id + ":" + i);
                        LockSupport.parkNanos(10_000);
                    }
                } catch (Throwable e) {
                    errors.add(e);
                } finally {
                    publishing.countDown();
                }
            }));
        }
        for (Thread thread : threads) thread.start();
        for (Thread thread : threads) thread.join();

        if (!errors.isEmpty()) throw new AssertionError(errors.size() + " threads failed", errors.peek());
        for (List<String> mine : received) {
            check(PUBLISHERS * MESSAGES_PER_PUBLISHER, mine.size());
            check(mine.size(), new HashSet<>(mine).size());
        }
    }

    private static void offsetAtOrPastEnd() {
        Partition partition = new Partition();
        partition.publish(new Message("k", "1"));
        check(1, partition.poll(0).size());
        check(0, partition.poll(1).size());
        check(0, partition.poll(5).size());
    }

    private void recreatedTopic() {
        topics.createTopic("t", 1);
        consumer.subscribe("c", "t");
        for (int i = 0; i < 5; i++) producer.publish("t", "k", "old-" + i);
        check(5, read("c").size());

        topics.deleteTopic("t");
        topics.createTopic("t", 1);
        for (int i = 0; i < 7; i++) producer.publish("t", "k", "new-" + i);
        check(7, read("c").size());
        check(0, read("c").size());
    }

    /** A read of the old topic must not move the offset of the new one. */
    private void recreateWhileReading() throws Exception {
        consumer.subscribe("c", "t");
        for (int round = 0; round < 2_000; round++) {
            topics.createTopic("t", 1);
            for (int i = 0; i < 50; i++) producer.publish("t", "k", "old-" + i);

            List<String> received = new ArrayList<>();
            Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
            Thread reader = new Thread(() -> {
                try {
                    received.addAll(read("c"));
                } catch (IllegalArgumentException e) {
                    // Expected when the read lands between delete and create.
                    if (!"TOPIC NOT FOUND".equals(e.getMessage())) errors.add(e);
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            reader.start();
            topics.deleteTopic("t");
            topics.createTopic("t", 1);
            for (int i = 0; i < 7; i++) producer.publish("t", "k", "new-" + i);
            reader.join();

            if (!errors.isEmpty()) throw new AssertionError("read failed", errors.peek());
            received.addAll(read("c"));
            check(7, (int) received.stream().filter(m -> m.startsWith("new-")).count());
            topics.deleteTopic("t");
        }
    }

    private void lowestHashCode() {
        String key = "polygenelubricants";
        check(Integer.MIN_VALUE, key.hashCode());
        topics.createTopic("t", 3);
        consumer.subscribe("c", "t");
        producer.publish("t", key, "hello");
        check(1, read("c").size());
    }

    private List<String> read(String consumerId) {
        List<String> payloads = new ArrayList<>();
        Map<Integer, List<Message>> result = consumer.consume(consumerId, "t");
        result.values().forEach(messages -> messages.forEach(m -> payloads.add(m.getPayload())));
        return payloads;
    }

    private static void check(int expected, int actual) {
        if (expected != actual) throw new AssertionError("expected " + expected + " but got " + actual);
    }

    private interface Test {
        void run() throws Exception;
    }

    private static boolean run(String name, Test test) {
        try {
            test.run();
            System.out.println("PASS  " + name);
            return true;
        } catch (Throwable e) {
            System.out.println("FAIL  " + name + ": " + e + (e.getCause() == null ? "" : " / " + e.getCause()));
            return false;
        }
    }
}

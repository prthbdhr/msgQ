# msgQ

[![Java](https://img.shields.io/badge/Java-17%2B-blue.svg)](https://www.java.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A small in-memory message queue in plain Java, inspired by Apache Kafka. It has topics, partitions and per-consumer offsets, with no external dependencies.

I built it to learn how a message broker works on the inside.

## Features

- Create and delete topics, each with its own number of partitions
- Publish messages with a key. The same key always goes to the same partition
- Subscribe and unsubscribe consumers
- Track an offset per consumer, topic and partition, so each read returns only new messages
- Keep messages in the order they were added to a partition
- Run producers and consumers on different threads

## How it works

```
Producer --> hash(key) % partitions --> Topic: payments
                                          P0  [m1][m4]
                                          P1  [m2]
                                          P2  [m3][m5]
                                            |
                      +---------------------+---------------------+
                      v                                           v
              Consumer "billing"                         Consumer "audit"
              own offset for P0, P1, P2                  own offset for P0, P1, P2
```

- Every subscribed consumer reads all partitions of the topic at its own pace.
- Reading does not remove messages, so consumers do not affect each other.
- Producers and consumers do not know about each other.

## Quick start

You need JDK 17 or newer. There is no build tool to install.

```bash
git clone https://github.com/prthbdhr/msgQ.git
cd msgQ
```

Create `Demo.java` in the project folder:

```java
import main.controller.*;
import main.db.InMemoryDatabase;
import main.service.*;

public class Demo {
    public static void main(String[] args) {
        InMemoryDatabase db = new InMemoryDatabase();
        SubscriptionService subscriptions = new SubscriptionService();
        MessageService messages = new MessageService(db, new OffsetService(), subscriptions);

        TopicController topics = new TopicController(new TopicService(db));
        ProducerController producer = new ProducerController(messages);
        ConsumerController consumer = new ConsumerController(messages, subscriptions);

        topics.createTopic("payments", 3);
        consumer.subscribe("billing", "payments");

        producer.publish("payments", "user-1", "paid 100");
        producer.publish("payments", "user-1", "paid 250");

        System.out.println(consumer.consume("billing", "payments")); // both messages, in order
        System.out.println(consumer.consume("billing", "payments")); // nothing new
    }
}
```

Compile and run on macOS or Linux:

```bash
javac -d out $(find . -name "*.java")
java -cp out Demo
```

The first read returns both messages in order. The second returns nothing new:

```
{0=[[Message -> Key : user-1 | Payload : paid 100 | ...], [Message -> Key : user-1 | Payload : paid 250 | ...]], 1=[], 2=[]}
{0=[], 1=[], 2=[]}
```

## Run the tests

The tests are plain Java too. They publish and read from several threads at once, and check the edge cases:

```bash
javac -d out $(find messageQueue storage -name "*.java")
java -cp out test.ConcurrencyTest
```

## Project structure

```
messageQueue/src/main
  controller/   entry points for topics, producers and consumers
  service/      publishing, consuming, offsets and subscriptions
  model/        Topic, Partition, Message
  utils/        picks the partition for a key
messageQueue/src/test
  ConcurrencyTest.java
storage/src/main
  db/           in-memory topic store
```

## Current limits

- Messages live in memory only and are lost when the program stops.
- Messages are never removed from a topic, so memory grows over time.
- The offset moves forward as soon as messages are read. There is no acknowledge or retry.
- Use one thread per consumer ID. Two threads sharing an ID can read the same message twice.

## Roadmap

- [ ] Unit tests
- [ ] Consumer groups and rebalancing
- [ ] Save messages to disk
- [ ] Message expiry
- [ ] Retry and dead-letter queues

## License

MIT. See [LICENSE](LICENSE).

## Author

[Parthib Dhar](https://github.com/prthbdhr)

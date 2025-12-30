# In-Memory Pub/Sub (Kafka-like) — LLD Prototype

## Summary

A minimal, in-memory, thread-safe pub/sub system that models a Kafka\-like design: topics with partitions, producers,
consumers, and consumer groups with partition assignment and offset tracking.

## Features

- Multiple publishers (producers)
- Multiple consumer groups with multiple consumers
- Topics with multiple partitions
- Pull-based consumers (poll)
- Per-consumer-group offsets per partition
- Simple partitioning: key-hash or round\-robin when key is null
- Basic even partition rebalancing across group members

## Components

- `Broker` — manages topics lifecycle
- `Topic` — contains fixed number of `Partition`s
- `Partition` — append\-only message store with offsets
- `Message` — offset, key, payload, timestamp
- `Producer` — publishes messages to a topic/partition
- `Consumer` — subscribes and polls messages from assigned partitions
- `ConsumerGroup` — manages membership, even partition assignment and committed offsets

## Design Notes

- Offsets are tracked per consumer group and partition. Consumers read from the committed offset and advance it on
  poll/commit.
- Rebalance strategy: even partition distribution among consumers subscribed to same topic.
- In-memory only — no persistence, replication or leader election.
- Thread-safe primitives used for concurrency (locks and atomics)

## How it works (quick)

1. Producers publish messages to a topic. A partition is chosen by key hash or round\-robin.
2. Consumer groups join and consumers subscribe to a topic.
3. ConsumerGroup assigns partitions evenly among subscribed consumers.
4. Consumers poll assigned partitions starting at the group's committed offsets; offsets are advanced per
   group/partition.
5. System is pull\-based — consumers request records.

## Example (expected behavior)

- Create topic `orders` with 3 partitions.
- Publish several messages with keys and without keys.
- Create consumer group with two consumers; partitions are split evenly (e.g., partitions 0,1,2 assigned across
  consumers).
- Each consumer polls and gets the messages from its assigned partitions starting from committed offsets.

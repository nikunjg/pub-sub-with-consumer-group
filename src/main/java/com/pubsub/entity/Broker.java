// src/main/java/org/example/Broker.java
package com.pubsub.entity;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class Broker {
    private final Map<String, Topic> topics = new ConcurrentHashMap<>();

    // Create topic, idempotent
    public Topic createTopic(String name, int partitions) {
        return topics.computeIfAbsent(name, n -> new Topic(n, partitions));
    }

    public Topic getTopic(String name) {
        return topics.get(name);
    }
}

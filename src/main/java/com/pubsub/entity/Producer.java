package com.pubsub.entity;

public class Producer {
    private final Broker broker;

    public Producer(Broker broker) {
        this.broker = broker;
    }

    public long publish(String topicName, String key, String payload) {
        Topic topic = broker.getTopic(topicName);
        if (topic == null) {
            throw new IllegalArgumentException("Topic not found: " + topicName);
        }
        Partition p = topic.getPartitionForKey(key);
        return p.append(key, payload);
    }
}

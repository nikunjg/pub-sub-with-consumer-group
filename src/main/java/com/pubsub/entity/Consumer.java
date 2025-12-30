package com.pubsub.entity;

import java.util.*;

public class Consumer {
    private final String id;
    private final Broker broker;
    private final ConsumerGroup group;
    private String subscribedTopic;

    public Consumer(String id, Broker broker, ConsumerGroup group) {
        this.id = id;
        this.broker = broker;
        this.group = group;
    }

    public String getId() {
        return id;
    }

    public String getSubscribedTopic() {
        return subscribedTopic;
    }

    public void subscribe(String topicName) {
        this.subscribedTopic = topicName;
        group.join(this);
    }

    // Poll method reads messages from assigned partitions starting at group's committed offsets
    public List<Message> poll(int maxRecords) {
        List<Message> out = new ArrayList<>();
        Topic topic = broker.getTopic(subscribedTopic);
        if (topic == null) {
            return out;
        }
        List<Integer> assignedPartitions = group.getAssignedPartitions(subscribedTopic, id);

        for (int assignPartition : assignedPartitions) {
            Partition partition = topic.getPartition(assignPartition);
            long offset = group.committedOffset(subscribedTopic, assignPartition);
            List<Message> msgs = partition.readFrom(offset, maxRecords - out.size());
            out.addAll(msgs);
            // advance group's offset to the next unread position (do not commit until commitOffset called)
            if (!msgs.isEmpty()) {
                long next = msgs.get(msgs.size() - 1).getOffset() + 1;
                group.commitOffset(subscribedTopic, assignPartition, next);
            }
            if (out.size() >= maxRecords) break;
        }
        return out;
    }
}

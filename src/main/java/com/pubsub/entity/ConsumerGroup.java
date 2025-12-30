package com.pubsub.entity;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/*
  ConsumerGroup holds:
  - members: consumerId -> Consumer
  - assignment: topic name -> (partitionId -> consumerId)
  - offsets: topic name -> (partitionId -> committedOffset (per group))
*/
public class ConsumerGroup {
    // Broker reference for rebalance lookup (simple static for demo)
    public static Broker cBroker;

    private final String groupId;
    private final Map<String, Consumer> members = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, String>> assignments = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, Long>> offsets = new ConcurrentHashMap<>();

    public ConsumerGroup(String groupId) {
        this.groupId = groupId;
    }

    public void join(Consumer c) {
        members.put(c.getId(), c);
        rebalance(c.getSubscribedTopic());
    }

    public void leave(Consumer c) {
        members.remove(c.getId());
        rebalance(c.getSubscribedTopic());
    }

    // even partition distribution for a topic
    private void rebalance(String topicName) {
        if (topicName == null)
            return;

        Topic topic = cBroker.getTopic(topicName);

        if (topic == null)
            return;

        List<Partition> partitions = topic.getPartitions();

        List<String> consumerIds = new ArrayList<>();

        for (Consumer c : members.values()) {
            if (topicName.equals(c.getSubscribedTopic())) {
                consumerIds.add(c.getId());
            }
        }

        Map<Integer, String> assignment = new HashMap<>();
        if (!consumerIds.isEmpty()) {
            for (int i = 0; i < partitions.size(); i++) {
                assignment.put(i, consumerIds.get(i % consumerIds.size()));
            }
        }
        assignments.put(topicName, assignment);
        // ensure offset map exists
        offsets.computeIfAbsent(topicName, k -> new ConcurrentHashMap<>());
    }

    // returns assigned partitions for a consumer in a topic
    public List<Integer> getAssignedPartitions(String topicName, String consumerId) {
        Map<Integer, String> assignment = assignments.get(topicName);

        if (assignment == null) {
            return Collections.emptyList();
        }
        List<Integer> res = new ArrayList<>();
        for (Map.Entry<Integer, String> e : assignment.entrySet()) {
            if (consumerId.equals(e.getValue())) {
                res.add(e.getKey());
            }
        }
        return res;
    }

    public long committedOffset(String topicName, int partitionId) {
        return offsets.getOrDefault(topicName, Collections.emptyMap()).getOrDefault(partitionId, 0L);
    }

    public void commitOffset(String topicName, int partitionId, long offset) {
        offsets.computeIfAbsent(topicName, t -> new ConcurrentHashMap<>()).put(partitionId, offset);
    }
}

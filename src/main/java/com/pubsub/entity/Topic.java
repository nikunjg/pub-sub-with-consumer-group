package com.pubsub.entity;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Topic {
    private final String name;
    private final List<Partition> partitions;
    private final AtomicInteger roundRobin = new AtomicInteger(0);

    public Topic(String name, int numPartitions) {
        this.name = name;
        this.partitions = new ArrayList<>(numPartitions);
        for (int i = 0; i < numPartitions; i++) {
            partitions.add(new Partition(i));
        }
    }

    public List<Partition> getPartitions() {
        return Collections.unmodifiableList(partitions);
    }

    public Partition getPartition(int id) {
        return partitions.get(id);
    }

    // simple key-hash or round-robin when key is null
    public Partition getPartitionForKey(String key) {
        int idx;
        if (key == null) {
            idx = Math.abs(roundRobin.getAndIncrement()) % partitions.size();
        } else {
            idx = Math.abs(key.hashCode()) % partitions.size();
        }
        return partitions.get(idx);
    }
}

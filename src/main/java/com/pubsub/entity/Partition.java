package com.pubsub.entity;

import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class Partition {
    private final int id;
    private final List<Message> messages = new ArrayList<>();
    private final AtomicLong offsetCounter = new AtomicLong(0);
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();

    public Partition(int id) {
        this.id = id;
    }

    // Append returns assigned offset
    public long append(String key, String payload) {
        long offset = offsetCounter.getAndIncrement();
        Message m = new Message(offset, key, payload, System.currentTimeMillis());
        rw.writeLock().lock();
        try {
            messages.add(m);
        } finally {
            rw.writeLock().unlock();
        }
        return offset;
    }

    // Read messages starting from offset (inclusive)
    public List<Message> readFrom(long offset, int maxCount) {
        rw.readLock().lock();
        try {
            int start = (int) offset;
            if (start >= messages.size()) {
                return Collections.emptyList();
            }
            int end = Math.min(messages.size(), start + maxCount);
            return new ArrayList<>(messages.subList(start, end));
        } finally {
            rw.readLock().unlock();
        }
    }
}

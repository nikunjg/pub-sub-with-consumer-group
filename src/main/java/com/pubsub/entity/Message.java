package com.pubsub.entity;

public class Message {
    private final long offset;
    private final String key;
    private final String payload;
    private final long timestamp;

    public Message(long offset, String key, String payload, long timestamp) {
        this.offset = offset;
        this.key = key;
        this.payload = payload;
        this.timestamp = timestamp;
    }

    public long getOffset() {
        return offset;
    }

    @Override
    public String toString() {
        return "Message{" + "offset=" + offset + ", key='" + key + '\'' + ", payload='" + payload + '\'' + ", timestamp=" + timestamp + '}';
    }
}

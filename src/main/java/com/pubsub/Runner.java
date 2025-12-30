package com.pubsub;

import com.pubsub.entity.*;

import java.util.List;

public class Runner {
    public static void main(String[] args) {
        Broker broker = new Broker();
        ConsumerGroup.cBroker = broker; // simple wiring for demo
        broker.createTopic("orders", 3);

        Producer p = new Producer(broker);
        p.publish("orders", "key1", "order-1");
        p.publish("orders", "key2", "order-2");
        p.publish("orders", null, "order-random");

        ConsumerGroup group = new ConsumerGroup("group-1");
        Consumer c1 = new Consumer("c1", broker, group);
        Consumer c2 = new Consumer("c2", broker, group);

        c1.subscribe("orders");
        c2.subscribe("orders");

        List<Message> msgs1 = c1.poll(10);
        System.out.println("c1 got: " + msgs1);

        List<Message> msgs2 = c2.poll(10);
        System.out.println("c2 got: " + msgs2);
    }
}

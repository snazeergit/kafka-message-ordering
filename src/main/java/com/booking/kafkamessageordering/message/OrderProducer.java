package com.booking.kafkamessageordering.message;

import com.booking.kafkamessageordering.record.OrderEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;


@Service
public class OrderProducer {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;
    @Value("${spring.kafka.topic.name}")
    private String topicName;

    public void processOrder(String orderId) {
        System.out.println("Processing order without key: " + orderId);

        OrderEvent event1 = new OrderEvent(orderId, 1, "OrderPlaced", Instant.now());
        OrderEvent event2 = new OrderEvent(orderId, 2, "PaymentProcessed", Instant.now());
        OrderEvent event3 = new OrderEvent(orderId, 3, "OrderShipped", Instant.now());
        OrderEvent event4 = new OrderEvent(orderId, 4, "OrderDelivered", Instant.now());

        //We are publishing the events in sequential order and kafka can not guarantee to publish iin the same order
        kafkaTemplate.send(topicName, orderId, event1).whenComplete((res, err) -> {
            RecordMetadata meta = res.getRecordMetadata();
            System.out.printf("PUBLISHED: partition=%d offset=%d orderId=%s seq=%d event=%s%n", meta.partition(), meta.offset(), event1.orderId(), event1.seq(), event1.eventType());
        });

        kafkaTemplate.send(topicName, orderId, event2).whenComplete((res, err) -> {
            RecordMetadata meta = res.getRecordMetadata();
            System.out.printf("PUBLISHED: partition=%d offset=%d orderId=%s seq=%d event=%s%n", meta.partition(), meta.offset(), event2.orderId(), event2.seq(), event2.eventType());
        });

        kafkaTemplate.send(topicName, orderId, event3).whenComplete((res, err) -> {
            RecordMetadata meta = res.getRecordMetadata();
            System.out.printf("PUBLISHED: partition=%d offset=%d orderId=%s seq=%d event=%s%n", meta.partition(), meta.offset(), event3.orderId(), event3.seq(), event3.eventType());
        });

        kafkaTemplate.send(topicName, orderId, event4).whenComplete((res, err) -> {
            RecordMetadata meta = res.getRecordMetadata();
            System.out.printf("PUBLISHED: partition=%d offset=%d orderId=%s seq=%d event=%s%n", meta.partition(), meta.offset(), event4.orderId(), event4.seq(), event4.eventType());
        });

        System.out.println("Completed processing order without key: " + orderId);
    }
}

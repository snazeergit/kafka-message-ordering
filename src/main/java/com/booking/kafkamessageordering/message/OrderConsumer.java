package com.booking.kafkamessageordering.message;

import com.booking.kafkamessageordering.record.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

//@Service
public class OrderConsumer {

    @KafkaListener(topics = "${spring.kafka.topic.name}", groupId = "order-group")
    public void consumeOrderEvent(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        System.out.printf("CONSUMER: partition=%d offset=%d orderId=%s seq=%d event=%s%n",
                record.partition(), record.offset(),
                event.orderId(), event.seq(), event.eventType());
    }

}

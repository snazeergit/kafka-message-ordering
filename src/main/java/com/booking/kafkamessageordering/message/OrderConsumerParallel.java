package com.booking.kafkamessageordering.message;

import com.booking.kafkamessageordering.record.OrderEvent;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class OrderConsumerParallel {

    /*
    Creates a thread pool that reuses a fixed number of 4 threads.
     */
    private final ExecutorService executorService = Executors.newFixedThreadPool(4);
    private final Map<Integer, ExecutorService> partitionExecutors = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "${spring.kafka.topic.name}",
            groupId = "order-group",
            properties = {"max.poll.records=500"}
    )
    public void consumeBatch(List<ConsumerRecord<String, OrderEvent>> records) {
        /* For demonstrating Consumer not consuming events in the order they were published. */
        //multipleThreadsRunningParallelly(records);

        /* For demonstrating Consumer consuming evets in the order they were published. */
        multipleThreadsRunningParallellyButMappedPerPartition(records);
    }

    /*
    Sends every record to the shared thread pool which has 4 worker threads.
    Records from the same partition can run at the same time, so they may end up in out of order.
    It will execute batch of record concurrently that does not guarantee the order.
    */
    private void multipleThreadsRunningParallelly(List<ConsumerRecord<String, OrderEvent>> records) {
        for (ConsumerRecord<String, OrderEvent> record : records) {
            executorService.submit(() -> {
                OrderEvent event = record.value();
                System.out.printf("CONSUMER (parallel) -> partition=%d offset=%d orderId=%s seq=%d event=%s%n",
                        record.partition(), record.offset(), event.orderId(), event.seq(), event.eventType());
            });
        }
    }

    /*
    Gives each partition its own single-thread executor. Different partitions
    can run at the same time, while records from one partition run in order.
    */
    private void multipleThreadsRunningParallellyButMappedPerPartition(List<ConsumerRecord<String, OrderEvent>> records) {
        for (ConsumerRecord<String, OrderEvent> record : records) {
            ExecutorService partitionExecutor = partitionExecutors.computeIfAbsent(
                    record.partition(), partition -> Executors.newSingleThreadExecutor());
            partitionExecutor.submit(() -> {
                OrderEvent event = record.value();
                System.out.printf("CONSUMER (partition-ordered) -> partition=%d offset=%d orderId=%s seq=%d event=%s%n",
                        record.partition(), record.offset(), event.orderId(), event.seq(), event.eventType());
            });
        }
    }

    @PreDestroy
    public void shutdownExecutors() {
        executorService.shutdown();
        partitionExecutors.values().forEach(ExecutorService::shutdown);
    }
}

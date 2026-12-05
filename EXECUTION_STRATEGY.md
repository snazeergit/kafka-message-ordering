
## Execution Strategy :
Kafka generally did not guarantee you event ordering, however when you publish fewer events they go to same partition it's not intentional and should not be taken for granted.

To replicate this behavior comment below property in [application.yml](src/main/resources/application.yml) and publish the evet and you see all goes to same partition.

```yml
spring:
    kafka:
        producer:
            properties:
                partitioner.class: org.apache.kafka.clients.producer.RoundRobinPartitioner
```

## Producer side Ordering
To demonstrate Kafka ordering is not guaranteed by publishing fewer events is very unlikely event, so we enable the above property explicitly that would publish events(even we have less events to publish) to partitions randomly that would break the order, you can follow the seq property in OrderEvent record to feel the order.

Now we've recreated the behavior that Kafka does not guarantee ordering, now we have to comment the above property in [application.yml](src/main/resources/application.yml).

To make Kafka to follow ordering, we pass orderId(any unique property from OrderEvent) as a partition key in send(-,-,-).

```
    kafkaTemplate.send(topicName, partitionKey, Event);
    
    kafkaTemplate.send(order-topic, orderId, orderEvent); //In our case
```

Provide any attribute(orderId, seq, eventType, ts) from [OrderEvent](src/main/java/com/booking/kafkamessageordering/record/OrderEvent.java) as partition key, so that any record that comes with same partition key, Kafka publishes those records with same partition key to the same partition and this is normal behavior of traditional Kafka.
```
    PUBLISHED: partition=1 offset=13 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=14 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=15 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=16 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER: partition=1 offset=13 orderId=100 seq=1 event=OrderPlaced
    CONSUMER: partition=1 offset=14 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER: partition=1 offset=15 orderId=100 seq=3 event=OrderShipped
    CONSUMER: partition=1 offset=16 orderId=100 seq=4 event=OrderDelivered
```
Remember that Kafka maintains the ordering while publishing the event to topic which means we are maintaining the ordering at Producer side however it is possible that consumer might not consumer the events in the same order as producer published when the consumers are configured run in parallel using multiple threads, then you never know which thread will run which partition for consuming events.

## Consumer Side Ordering
To demonstrate this scenario we will make the consumer to consume records parallelly using ```multipleThreadsRunningParallelly(records)``` and comment the method
```multipleThreadsRunningParallellyButMappedPerPartition(records)``` in [OrderConsumerParallel.java](src/main/java/com/booking/kafkamessageordering/message/OrderConsumerParallel.java), however it is highly possible that Consumer can consume events 
in the order they published however it's not intentional, if we keep on publishing events you might see the ordering mismatch happening, in our case it happened in 5th request 
that's why you see the offset 16 for the last set events consumed.

Please uncomment the below property in [application.yml](src/main/resources/application.yml)

```yml
spring:
  kafka:
    consumer:
      listener:
        type: batch
```

```
    PUBLISHED: partition=1 offset=0 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=1 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=2 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=3 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (parallel) -> partition=1 offset=0 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (parallel) -> partition=1 offset=1 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (parallel) -> partition=1 offset=2 orderId=100 seq=3 event=OrderShipped
    CONSUMER (parallel) -> partition=1 offset=3 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=4 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=5 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=6 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=7 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (parallel) -> partition=1 offset=4 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (parallel) -> partition=1 offset=5 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (parallel) -> partition=1 offset=6 orderId=100 seq=3 event=OrderShipped
    CONSUMER (parallel) -> partition=1 offset=7 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=8 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=9 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=10 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=11 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (parallel) -> partition=1 offset=8 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (parallel) -> partition=1 offset=11 orderId=100 seq=4 event=OrderDelivered
    CONSUMER (parallel) -> partition=1 offset=9 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (parallel) -> partition=1 offset=10 orderId=100 seq=3 event=OrderShipped
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=12 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=13 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=14 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=15 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (parallel) -> partition=1 offset=12 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (parallel) -> partition=1 offset=13 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (parallel) -> partition=1 offset=14 orderId=100 seq=3 event=OrderShipped
    CONSUMER (parallel) -> partition=1 offset=15 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=16 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=17 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=18 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=19 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (parallel) -> partition=1 offset=16 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (parallel) -> partition=1 offset=19 orderId=100 seq=4 event=OrderDelivered
    CONSUMER (parallel) -> partition=1 offset=17 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (parallel) -> partition=1 offset=18 orderId=100 seq=3 event=OrderShipped
```
**In the above consumer logs shows the missing ordering if you see the seq or the event.**

To maintain the order at Consumer side we align each partition with a worker thread from the thread pool we have created so that events order in each partition will be preserved. 

To do this uncomment the ```multipleThreadsRunningParallellyButMappedPerPartition(records)```  and comment ```multipleThreadsRunningParallelly(records)``` in [OrderConsumerParallel.java](src/main/java/com/booking/kafkamessageordering/message/OrderConsumerParallel.java)

If we observe the below logs from Consumer they followed the events order as they were published.

```
    PUBLISHED: partition=1 offset=0 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=1 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=2 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=3 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=0 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=1 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=2 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=3 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=4 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=5 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=6 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=7 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=4 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=5 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=6 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=7 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=8 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=9 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=10 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=11 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=8 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=9 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=10 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=11 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=12 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=13 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=14 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=15 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=12 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=13 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=14 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=15 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=16 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=17 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=18 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=19 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=16 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=17 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=18 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=19 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=20 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=21 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=22 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=23 orderId=100 seq=4 event=OrderDelivered
    
    CONSUMER (partition-ordered) -> partition=1 offset=20 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=21 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=22 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=23 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    PUBLISHED: partition=1 offset=24 orderId=100 seq=1 event=OrderPlaced
    PUBLISHED: partition=1 offset=25 orderId=100 seq=2 event=PaymentProcessed
    PUBLISHED: partition=1 offset=26 orderId=100 seq=3 event=OrderShipped
    PUBLISHED: partition=1 offset=27 orderId=100 seq=4 event=OrderDelivered
    --------------------------------------------------------------------
    CONSUMER (partition-ordered) -> partition=1 offset=24 orderId=100 seq=1 event=OrderPlaced
    CONSUMER (partition-ordered) -> partition=1 offset=25 orderId=100 seq=2 event=PaymentProcessed
    CONSUMER (partition-ordered) -> partition=1 offset=26 orderId=100 seq=3 event=OrderShipped
    CONSUMER (partition-ordered) -> partition=1 offset=27 orderId=100 seq=4 event=OrderDelivered
```
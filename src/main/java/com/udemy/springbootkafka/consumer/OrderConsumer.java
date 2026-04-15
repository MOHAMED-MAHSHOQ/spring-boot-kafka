package com.udemy.springbootkafka.consumer;
import com.udemy.springbootkafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderConsumer {
    @KafkaListener(
            topics = "${app.kafka.topic.orders}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        try {
            OrderEvent event = record.value();

            log.info("Received | partition={} offset={} key={} | order={} status={}",
                    record.partition(),
                    record.offset(),
                    record.key(),
                    event.getOrderId(),
                    event.getStatus());
            processOrder(event);

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Processing failed for record at offset {}: {}",
                    record.offset(), e.getMessage());
        }
    }

    private void processOrder(OrderEvent event) {
        log.info("Processing order: {}", event);
    }
}
package com.example.producer.service;

import com.example.producer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class OrderProducerService {

    private static final Logger log = LoggerFactory.getLogger(OrderProducerService.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${kafka.topic.order-created}")
    private String topic;

    public OrderProducerService(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // 每 200ms 送一筆，等效每秒 5 筆
    @Scheduled(fixedRate = 200)
    public void sendOrderEvent() {
        OrderEvent event = OrderEvent.random();
        // orderId 作為 key，Kafka 用 key hash 決定寫入哪個 partition，確保同一訂單有序
        kafkaTemplate.send(topic, event.getOrderId(), event)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("[SENT] orderId={} partition={} offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                } else {
                    log.error("[FAIL] orderId={} error={}", event.getOrderId(), ex.getMessage());
                }
            });
    }
}

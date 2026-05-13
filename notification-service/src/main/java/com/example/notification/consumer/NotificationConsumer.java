package com.example.notification.consumer;

import com.example.notification.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @KafkaListener(
        topics = "${kafka.topic.order-created}",
        groupId = "notification-group"
    )
    public void consume(OrderEvent event) {
        log.info("[NOTIFICATION] Sending notification | orderId={} customerId={}",
            event.getOrderId(), event.getCustomerId());
    }
}

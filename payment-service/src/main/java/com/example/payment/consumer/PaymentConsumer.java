package com.example.payment.consumer;

import com.example.payment.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentConsumer.class);

    @KafkaListener(
        topics = "${kafka.topic.order-created}",
        groupId = "payment-group"
    )
    public void consume(OrderEvent event) {
        log.info("[PAYMENT] Processing payment | orderId={} customerId={} amount={}",
            event.getOrderId(), event.getCustomerId(), event.getAmount());
    }
}

package com.example.inventory.consumer;

import com.example.inventory.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    @KafkaListener(
        topics = "${kafka.topic.order-created}",
        groupId = "inventory-group"        // 此 group 消費進度與其他 group 完全獨立
    )
    public void consume(OrderEvent event) {
        log.info("[INVENTORY] Deducting stock | orderId={} productId={} qty={}",
            event.getOrderId(), event.getProductId(), event.getQuantity());
    }
}

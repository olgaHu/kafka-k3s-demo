package com.example.producer.model;

import java.time.Instant;
import java.util.UUID;

public class OrderEvent {

    private String orderId;
    private String customerId;
    private String productId;
    private int    quantity;
    private double amount;
    private String status;
    private long   timestamp;

    public OrderEvent() {}

    public static OrderEvent random() {
        OrderEvent e = new OrderEvent();
        e.orderId    = UUID.randomUUID().toString();
        e.customerId = "CUST-" + (int)(Math.random() * 1000);
        e.productId  = "PROD-" + (int)(Math.random() * 100);
        e.quantity   = (int)(Math.random() * 5) + 1;
        e.amount     = Math.round((Math.random() * 990 + 10) * 100.0) / 100.0;
        e.status     = "CREATED";
        e.timestamp  = Instant.now().toEpochMilli();
        return e;
    }

    public String getOrderId()    { return orderId; }
    public String getCustomerId() { return customerId; }
    public String getProductId()  { return productId; }
    public int    getQuantity()   { return quantity; }
    public double getAmount()     { return amount; }
    public String getStatus()     { return status; }
    public long   getTimestamp()  { return timestamp; }

    public void setOrderId(String v)    { orderId = v; }
    public void setCustomerId(String v) { customerId = v; }
    public void setProductId(String v)  { productId = v; }
    public void setQuantity(int v)      { quantity = v; }
    public void setAmount(double v)     { amount = v; }
    public void setStatus(String v)     { status = v; }
    public void setTimestamp(long v)    { timestamp = v; }
}

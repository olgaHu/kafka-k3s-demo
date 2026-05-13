package com.example.notification.model;

public class OrderEvent {

    private String orderId;
    private String customerId;
    private String productId;
    private int    quantity;
    private double amount;
    private String status;
    private long   timestamp;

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

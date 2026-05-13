package com.example.inventory.model;

// 與 producer 的 OrderEvent 結構相同，但各服務各自定義，不共用 jar
// JSON 反序列化只依賴欄位名稱，不依賴 class path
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

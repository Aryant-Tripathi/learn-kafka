package com.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * OrderEvent - A sample POJO representing an order event for Kafka serialization.
 *
 * This class demonstrates:
 * - A typical domain event that would be published to Kafka
 * - Fields of various types (String, BigDecimal, enum, LocalDateTime)
 * - JSON serialization compatibility with Jackson
 *
 * Note: We avoid Lombok here to keep the learning material explicit.
 * In production code, you would typically use @Data or records.
 */
public class OrderEvent {

    /**
     * Unique identifier for the order.
     * Often used as the Kafka message key to ensure all events
     * for the same order go to the same partition (ordering guarantee).
     */
    private String orderId;

    /** Customer who placed the order. */
    private String customerId;

    /** Product being ordered. */
    private String product;

    /** Quantity ordered. */
    private int quantity;

    /** Total price of the order. */
    private BigDecimal totalPrice;

    /** Current status of the order. */
    private OrderStatus status;

    /** When the order event was created. */
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime createdAt;

    /**
     * Enum representing possible order statuses.
     * Each status transition could be a separate Kafka event.
     */
    public enum OrderStatus {
        CREATED,
        CONFIRMED,
        PROCESSING,
        SHIPPED,
        DELIVERED,
        CANCELLED
    }

    // -------------------------------------------------------------------------
    // Constructors
    // -------------------------------------------------------------------------

    /** Default constructor required by Jackson for deserialization. */
    public OrderEvent() {
    }

    /** All-args constructor for convenient creation. */
    public OrderEvent(String orderId, String customerId, String product,
                      int quantity, BigDecimal totalPrice, OrderStatus status,
                      LocalDateTime createdAt) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.product = product;
        this.quantity = quantity;
        this.totalPrice = totalPrice;
        this.status = status;
        this.createdAt = createdAt;
    }

    // -------------------------------------------------------------------------
    // Getters and Setters
    // -------------------------------------------------------------------------

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getProduct() {
        return product;
    }

    public void setProduct(String product) {
        this.product = product;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public BigDecimal getTotalPrice() {
        return totalPrice;
    }

    public void setTotalPrice(BigDecimal totalPrice) {
        this.totalPrice = totalPrice;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public void setStatus(OrderStatus status) {
        this.status = status;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    // -------------------------------------------------------------------------
    // toString (useful for logging)
    // -------------------------------------------------------------------------

    @Override
    public String toString() {
        return "OrderEvent{" +
                "orderId='" + orderId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", product='" + product + '\'' +
                ", quantity=" + quantity +
                ", totalPrice=" + totalPrice +
                ", status=" + status +
                ", createdAt=" + createdAt +
                '}';
    }
}

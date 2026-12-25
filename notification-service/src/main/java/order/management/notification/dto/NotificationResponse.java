package order.management.notification.dto;

import order.management.notification.event.OrderEventType;
import order.management.notification.event.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record NotificationResponse(
        UUID eventId,
        OrderEventType eventType,
        UUID orderId,
        String customerName,
        String customerEmail,
        String productName,
        Integer quantity,
        BigDecimal totalAmount,
        OrderStatus previousStatus,
        OrderStatus currentStatus,
        String message,
        String topic,
        int partition,
        long offset,
        Instant receivedAt
) {
}

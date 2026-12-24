package order.management.notification.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

// Independent copy of the event contract owned by Notification Service.
// This keeps both microservices decoupled at the code and deployment level.
public record OrderEvent(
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
        Instant occurredAt
) {
}

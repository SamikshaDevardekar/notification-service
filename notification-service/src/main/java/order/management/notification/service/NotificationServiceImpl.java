package order.management.notification.service;

import lombok.extern.slf4j.Slf4j;
import order.management.notification.dto.NotificationResponse;
import order.management.notification.event.OrderEvent;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedDeque;

@Slf4j
@Service
public class NotificationServiceImpl implements NotificationService {

    private static final int MAX_HISTORY = 200;

    // Lightweight in-memory history so the frontend UI can display live Kafka notifications.
    private final Deque<NotificationResponse> notifications = new ConcurrentLinkedDeque<>();

    @Override
    public void processOrderEvent(OrderEvent event, String topic, int partition, long offset) {
        String message = formatMessage(event);
        log.info("[NOTIFICATION -> {}] {}", event.customerEmail(), message);

        NotificationResponse record = new NotificationResponse(
                event.eventId(),
                event.eventType(),
                event.orderId(),
                event.customerName(),
                event.customerEmail(),
                event.productName(),
                event.quantity(),
                event.totalAmount(),
                event.previousStatus(),
                event.currentStatus(),
                message,
                topic,
                partition,
                offset,
                Instant.now()
        );

        notifications.addFirst(record);
        while (notifications.size() > MAX_HISTORY) {
            notifications.pollLast();
        }
    }

    @Override
    public List<NotificationResponse> getNotifications(UUID orderId) {
        if (orderId == null) {
            return List.copyOf(notifications);
        }
        return notifications.stream()
                .filter(n -> orderId.equals(n.orderId()))
                .toList();
    }

    @Override
    public void clearNotifications() {
        notifications.clear();
    }

    private String formatMessage(OrderEvent event) {
        return switch (event.eventType()) {
            case ORDER_CREATED -> String.format(
                    "Dear %s, your order %s for %d x '%s' (Total: %s) has been placed! Status: %s",
                    event.customerName(),
                    event.orderId(),
                    event.quantity(),
                    event.productName(),
                    event.totalAmount(),
                    event.currentStatus()
            );
            case ORDER_STATUS_UPDATED -> String.format(
                    "Dear %s, your order %s status changed from %s to %s.",
                    event.customerName(),
                    event.orderId(),
                    event.previousStatus(),
                    event.currentStatus()
            );
            case ORDER_CANCELLED -> String.format(
                    "Dear %s, your order %s for '%s' has been CANCELLED (previous status: %s).",
                    event.customerName(),
                    event.orderId(),
                    event.productName(),
                    event.previousStatus()
            );
        };
    }
}

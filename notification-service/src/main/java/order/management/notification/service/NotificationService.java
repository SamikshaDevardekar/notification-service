package order.management.notification.service;

import order.management.notification.dto.NotificationResponse;
import order.management.notification.event.OrderEvent;

import java.util.List;
import java.util.UUID;

public interface NotificationService {

    void processOrderEvent(OrderEvent event, String topic, int partition, long offset);

    List<NotificationResponse> getNotifications(UUID orderId);

    void clearNotifications();
}

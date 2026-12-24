package order.management.notification.service;

import order.management.notification.event.OrderEvent;

public interface NotificationService {

    void processOrderEvent(OrderEvent event);
}

package order.management.notification.service;

import lombok.extern.slf4j.Slf4j;
import order.management.notification.event.OrderEvent;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class NotificationServiceImpl implements NotificationService {

    @Override
    public void processOrderEvent(OrderEvent event) {
        switch (event.eventType()) {
            case ORDER_CREATED -> log.info(
                    "[NOTIFICATION -> {}] Dear {}, your order {} for {} x '{}' (Total: {}) has been placed! Status: {}",
                    event.customerEmail(),
                    event.customerName(),
                    event.orderId(),
                    event.quantity(),
                    event.productName(),
                    event.totalAmount(),
                    event.currentStatus()
            );
            case ORDER_STATUS_UPDATED -> log.info(
                    "[NOTIFICATION -> {}] Dear {}, your order {} status changed from {} to {}.",
                    event.customerEmail(),
                    event.customerName(),
                    event.orderId(),
                    event.previousStatus(),
                    event.currentStatus()
            );
            case ORDER_CANCELLED -> log.info(
                    "[NOTIFICATION -> {}] Dear {}, your order {} for '{}' has been CANCELLED (previous status: {}).",
                    event.customerEmail(),
                    event.customerName(),
                    event.orderId(),
                    event.productName(),
                    event.previousStatus()
            );
        }
    }
}

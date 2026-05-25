package com.assignment.inventory.model.event;

public record OrderPlacedEvent(
        Integer orderId,
        Integer customerId,
        Integer productId,
        Integer quantity
) {
}

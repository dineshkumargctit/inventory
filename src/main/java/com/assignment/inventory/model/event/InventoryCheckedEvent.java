package com.assignment.inventory.model.event;

public record InventoryCheckedEvent(
        Integer orderId,
        Integer productId,
        boolean isAvailable,
        String remarks
) {
}

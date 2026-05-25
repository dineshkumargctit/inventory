package com.assignment.inventory.service;

import com.assignment.inventory.model.entity.Inventory;
import com.assignment.inventory.model.event.InventoryCheckedEvent;
import com.assignment.inventory.model.event.OrderPlacedEvent;
import com.assignment.inventory.repo.InventoryRepository;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class OrderProcessService {
    private final InventoryRepository inventoryRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;


    public OrderProcessService(InventoryRepository inventoryRepository, KafkaTemplate<String, Object> kafkaTemplate) {
        this.inventoryRepository = inventoryRepository;
        this.kafkaTemplate = kafkaTemplate;
    }
    @KafkaListener(topics = "order-placed-topic", groupId = "inventory-processor-group")
    @Transactional
    public void processOrderVerification(OrderPlacedEvent event, Acknowledgment ack) throws Exception {
        log.info("Processing allocation request for product: {}, units: {}", event.productId(), event.quantity());

        boolean allocationSuccess = false;
        String message = "Out of Stock";


        Inventory inventory = inventoryRepository.findById(event.productId()).orElse(null);

        if (inventory != null && inventory.getAvailableStock() >= event.quantity()) {
            // Deduct stock safely
            inventory.setAvailableStock(inventory.getAvailableStock() - event.quantity());
            inventoryRepository.save(inventory);
            allocationSuccess = true;
            message = "Stock reserved successfully";
        }
        ack.acknowledge();

        // Fire response back via feedback stream loop
        InventoryCheckedEvent responseEvent = new InventoryCheckedEvent(
                event.orderId(), event.productId(), allocationSuccess, message
        );

        kafkaTemplate.send("inventory-checked-topic",  String.valueOf(event.orderId()), responseEvent).get();
        log.info("Dispatched validation feedback message back for execution context: {}", event.orderId());
    }

}

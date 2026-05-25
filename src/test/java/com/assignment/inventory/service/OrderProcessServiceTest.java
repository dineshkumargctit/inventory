package com.assignment.inventory.service;
import com.assignment.inventory.model.entity.Inventory;
import com.assignment.inventory.model.event.InventoryCheckedEvent;
import com.assignment.inventory.model.event.OrderPlacedEvent;
import com.assignment.inventory.repo.InventoryRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OrderProcessServiceTest {
    @Mock
    private InventoryRepository inventoryRepository;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Mock
    private Acknowledgment acknowledgment;

    @InjectMocks
    private OrderProcessService orderProcessService;

    private OrderPlacedEvent sampleEvent;
    private Integer productId;
    private Integer orderId;

    @BeforeEach
    void setUp() {
        orderId = 5001;
        productId = 202;
        // Mocking OrderPlacedEvent record (orderId, customerId, productId, quantity)
        sampleEvent = new OrderPlacedEvent(orderId, 1, productId, 5);
    }

    @Test
    void processOrderVerification_StockSufficient_ShouldDeductStockAndSendSuccessEvent() throws Exception {
        // Arrange
        Inventory mockInventory = new Inventory();
        mockInventory.setProductId(productId);
        mockInventory.setAvailableStock(10); // 10 available, 5 requested

        when(inventoryRepository.findById(productId)).thenReturn(Optional.of(mockInventory));

        // Mocking Kafka future block setup to prevent NullPointerException on .get()
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(kafkaTemplate.send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), any(InventoryCheckedEvent.class)))
                .thenReturn(future);

        // Act
        orderProcessService.processOrderVerification(sampleEvent, acknowledgment);

        // Assert
        // 1. Verify stock deduction (10 - 5 = 5)
        assertEquals(5, mockInventory.getAvailableStock());
        verify(inventoryRepository, times(1)).save(mockInventory);

        // 2. Verify Kafka manual Acknowledgment was called
        verify(acknowledgment, times(1)).acknowledge();

        // 3. Verify outgoing event details
        ArgumentCaptor<InventoryCheckedEvent> eventCaptor = ArgumentCaptor.forClass(InventoryCheckedEvent.class);
        verify(kafkaTemplate, times(1)).send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), eventCaptor.capture());

        InventoryCheckedEvent capturedEvent = eventCaptor.getValue();
        assertTrue(capturedEvent.isAvailable()); // should be true
        assertEquals("Stock reserved successfully", capturedEvent.remarks());
        assertEquals(productId, capturedEvent.productId());
    }

    @Test
    void processOrderVerification_OutOfStock_ShouldNotDeductAndSendFailureEvent() throws Exception {
        // Arrange
        Inventory mockInventory = new Inventory();
        mockInventory.setProductId(productId);
        mockInventory.setAvailableStock(3); // Only 3 available, 5 requested

        when(inventoryRepository.findById(productId)).thenReturn(Optional.of(mockInventory));

        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(kafkaTemplate.send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), any(InventoryCheckedEvent.class)))
                .thenReturn(future);

        // Act
        orderProcessService.processOrderVerification(sampleEvent, acknowledgment);

        // Assert
        // 1. Stock should remain unchanged, save should never be invoked
        assertEquals(3, mockInventory.getAvailableStock());
        verify(inventoryRepository, never()).save(any(Inventory.class));

        // 2. Acknowledgment must still happen so the message isn't infinitely retried in loop
        verify(acknowledgment, times(1)).acknowledge();

        // 3. Verify failure event payload
        ArgumentCaptor<InventoryCheckedEvent> eventCaptor = ArgumentCaptor.forClass(InventoryCheckedEvent.class);
        verify(kafkaTemplate, times(1)).send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), eventCaptor.capture());

        InventoryCheckedEvent capturedEvent = eventCaptor.getValue();
        assertFalse(capturedEvent.isAvailable()); // should be false
        assertEquals("Out of Stock", capturedEvent.remarks());
    }

    @Test
    void processOrderVerification_ProductNotFound_ShouldSendFailureEvent() throws Exception {
        // Arrange
        when(inventoryRepository.findById(productId)).thenReturn(Optional.empty()); // DB returns nothing

        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(kafkaTemplate.send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), any(InventoryCheckedEvent.class)))
                .thenReturn(future);

        // Act
        orderProcessService.processOrderVerification(sampleEvent, acknowledgment);

        // Assert
        verify(inventoryRepository, never()).save(any(Inventory.class));
        verify(acknowledgment, times(1)).acknowledge();

        ArgumentCaptor<InventoryCheckedEvent> eventCaptor = ArgumentCaptor.forClass(InventoryCheckedEvent.class);
        verify(kafkaTemplate, times(1)).send(eq("inventory-checked-topic"), eq(String.valueOf(orderId)), eventCaptor.capture());

        InventoryCheckedEvent capturedEvent = eventCaptor.getValue();
        assertFalse(capturedEvent.isAvailable());
        assertEquals("Out of Stock", capturedEvent.remarks());
    }
}

package com.assignment.inventory.config;

import com.assignment.inventory.model.entity.Inventory;
import com.assignment.inventory.repo.InventoryRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.kafka.support.converter.StringJacksonJsonMessageConverter;

@Configuration
public class InventoryConfig {

    @Bean
    CommandLineRunner seedDatabase(InventoryRepository inventoryRepository) {
        return args -> {
            // Seed a high-demand item with plenty of stock, and a scarce item
            inventoryRepository.save(new Inventory(100, "Wireless Headset", 50));
            inventoryRepository.save(new Inventory(101, "Wireless  Keyboard", 20));
            inventoryRepository.save(new Inventory(102, "Wireless  InEar Phone", 10));
            inventoryRepository.save(new Inventory(103, "Wireless  Mouse", 2));
            inventoryRepository.save(new Inventory(200, "Wired Headset", 50));
            inventoryRepository.save(new Inventory(201, "Wired  Keyboard", 20));
            inventoryRepository.save(new Inventory(202, "Wired  InEar Phone", 10));
            inventoryRepository.save(new Inventory(203, "Wired  Mouse", 2));
        };
    }

    @Bean
    public RecordMessageConverter multiTypeConverter() {
        // This programmatic bean forces Spring Boot to automatically map
        // incoming JSON text into your local OrderPlacedEvent method parameters.
        return new StringJacksonJsonMessageConverter();
    }
}

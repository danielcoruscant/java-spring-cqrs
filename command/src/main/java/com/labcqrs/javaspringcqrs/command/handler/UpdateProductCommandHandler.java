package com.labcqrs.javaspringcqrs.command.handler;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.domain.dto.UpdateProductCommand;
import com.labcqrs.javaspringcqrs.command.repository.ProductRepository;
import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class UpdateProductCommandHandler implements CommandHandler<UpdateProductCommand> {

    final private ProductRepository productRepository;

    private final KafkaTemplate<String, CommandEvent<?>> kafkaTemplate;

    @Override
    @Transactional
    public void handle(UpdateProductCommand command) {
        var product = productRepository.findById(command.getId())
                .orElseThrow(() -> new RuntimeException("Product not found"));
        var updateProduct = product.toBuilder()
                .name(command.getName())
                .description(command.getDescription())
                .imageUrl(command.getImageUrl())
                .value(command.getValue())
                .build();

        productRepository.save(updateProduct);
        kafkaTemplate.send("tp-query", new CommandEvent<>(EventType.PRODUCT_UPDATED, updateProduct));
    }

}

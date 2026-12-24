package com.labcqrs.javaspringcqrs.command.handler;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.dto.CreateProductCommand;
import com.labcqrs.javaspringcqrs.command.repository.ProductRepository;
import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class CreateProductCommandHandler implements CommandHandler<CreateProductCommand> {

    private final ProductRepository productRepository;

    private final KafkaTemplate<String, CommandEvent<?>> kafkaTemplate;

    @Override
    @Transactional
    public void handle(CreateProductCommand command) {
        var product = Product.builder()
                .id(null)
                .name(command.getName())
                .imageUrl(command.getImageUrl())
                .description(command.getDescription())
                .value(command.getValue())
                .build();

        productRepository.save(product);
        kafkaTemplate.send("tp-query", new CommandEvent<>(EventType.PRODUCT_CREATED, product));
    }

}

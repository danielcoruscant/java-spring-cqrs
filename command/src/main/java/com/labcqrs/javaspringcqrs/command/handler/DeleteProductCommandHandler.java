package com.labcqrs.javaspringcqrs.command.handler;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.domain.dto.DeleteProductCommand;
import com.labcqrs.javaspringcqrs.command.repository.ProductRepository;
import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class DeleteProductCommandHandler implements CommandHandler<DeleteProductCommand> {

    final private ProductRepository productRepository;

    private final KafkaTemplate<String, CommandEvent<?>> kafkaTemplate;

    @Override
    @Transactional
    public void handle(DeleteProductCommand command) {
        if (!productRepository.existsById(command.getId())) {
            throw new IllegalArgumentException("Product with id " + command.getId() + " does not exist");
        }

        productRepository.deleteById(command.getId());
        kafkaTemplate.send("tp-query", new CommandEvent<>(EventType.PRODUCT_DELETED, command.getId()));
    }

}

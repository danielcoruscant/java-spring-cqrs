package com.labcqrs.javaspringcqrs.command.controller;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.command.bus.CommandBus;
import com.labcqrs.javaspringcqrs.command.domain.dto.CreateProductCommand;
import com.labcqrs.javaspringcqrs.command.domain.dto.DeleteProductCommand;
import com.labcqrs.javaspringcqrs.command.domain.dto.UpdateProductCommand;

import jakarta.validation.Valid;
import lombok.AllArgsConstructor;

@RestController
@RequestMapping("/api/v1/products")
@AllArgsConstructor
public class ProductCommandController {

    final private CommandBus commandBus;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public void createProduct(@RequestBody @Valid CreateProductCommand command) {
        commandBus.execute(command);
    }

    @PutMapping("/{id}")
    @ResponseStatus(HttpStatus.OK)
    public void updateProduct(@PathVariable Integer id, @RequestBody @Valid UpdateProductCommand command) {
        command.setId(id);
        commandBus.execute(command);
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteProduct(@PathVariable Integer id) {
        commandBus.execute(new DeleteProductCommand(id));
    }

}

package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.labcqrs.javaspringcqrs.command.application.IdempotencyConflictException;
import com.labcqrs.javaspringcqrs.command.application.ProductNotFoundException;
import com.labcqrs.javaspringcqrs.command.application.exception.PublicationPendingException;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler.ProductCommandExceptionHandler;

class ProductCommandControllerTest {
    @Test
    void mapsCommandExceptionsToEmptyHttpResponses() throws Exception {
        var commands = mock(CommandBus.class);
        var mvc = MockMvcBuilders.standaloneSetup(new ProductCommandController(commands))
                .setControllerAdvice(new ProductCommandExceptionHandler()).build();
        doThrow(new IdempotencyConflictException())
                .doThrow(new ProductNotFoundException(42))
                .doThrow(new IllegalArgumentException("Invalid rating"))
                .doThrow(new PublicationPendingException(42))
                .when(commands).execute(any());

        mvc.perform(post("/api/v1/products").header("Idempotency-Key", "key")
                        .contentType(MediaType.APPLICATION_JSON).content("""
                                {"name":"Cup","description":"Ceramic","imageUrl":"image","value":10}
                                """))
                .andExpect(status().isConflict()).andExpect(content().string(""));
        var review = post("/api/v1/reviews").contentType(MediaType.APPLICATION_JSON).content("""
                {"productId":42,"userName":"Ana","rating":5}
                """);
        mvc.perform(review).andExpect(status().isNotFound()).andExpect(content().string(""));
        mvc.perform(review).andExpect(status().isBadRequest()).andExpect(content().string(""));
        mvc.perform(review).andExpect(status().isServiceUnavailable()).andExpect(content().string(""));
    }
}

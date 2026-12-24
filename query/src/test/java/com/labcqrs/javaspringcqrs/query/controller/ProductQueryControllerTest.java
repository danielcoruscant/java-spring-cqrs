package com.labcqrs.javaspringcqrs.query.controller;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.math.BigDecimal;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.service.ProductQueryService;

class ProductQueryControllerTest {

    private final ProductQueryService service = mock(ProductQueryService.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new ProductQueryController(service)).build();
    private final Product product = new Product(1, "Product", "Description", BigDecimal.TEN, "image", List.of());

    @Test
    void returnsProductsAsJson() throws Exception {
        when(service.getAllProducts()).thenReturn(List.of(product));

        mvc.perform(get("/api/v1/products/query"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$[0].id").value(1))
                .andExpect(jsonPath("$[0].name").value("Product"));
    }

    @Test
    void returnsFilteredProductsAsJson() throws Exception {
        when(service.getProductsByName("missing")).thenReturn(List.of());

        mvc.perform(get("/api/v1/products/query").param("name", "missing"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("[]"));

        verify(service).getProductsByName("missing");
    }

    @Test
    void returnsProductByIdAsJson() throws Exception {
        when(service.getProductById(1)).thenReturn(product);

        mvc.perform(get("/api/v1/products/query/1"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(1))
                .andExpect(jsonPath("$.name").value("Product"));
    }
}

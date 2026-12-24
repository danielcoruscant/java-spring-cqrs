package com.labcqrs.javaspringcqrs.command.domain.dto;

import java.math.BigDecimal;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@AllArgsConstructor
@NoArgsConstructor
public class UpdateProductCommand implements CommandDTO {

    @Setter
    private Integer id;
    @NotBlank
    private String name;
    @NotBlank
    private String description;
    private String imageUrl;
    private BigDecimal value;

}

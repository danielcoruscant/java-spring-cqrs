package com.labcqrs.javaspringcqrs.command.domain.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Getter
@NoArgsConstructor
@AllArgsConstructor
public class CreateReviewCommand implements CommandDTO {

    @NotNull
    private Integer id;
    @NotBlank
    private String userName;
    @NotNull
    private Integer rating;
    @NotNull
    private Integer productId;

}

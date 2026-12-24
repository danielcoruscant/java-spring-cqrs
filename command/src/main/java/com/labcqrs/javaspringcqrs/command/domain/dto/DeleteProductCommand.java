package com.labcqrs.javaspringcqrs.command.domain.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Getter
@AllArgsConstructor
@NoArgsConstructor
public class DeleteProductCommand implements CommandDTO {

    private Integer id;

}

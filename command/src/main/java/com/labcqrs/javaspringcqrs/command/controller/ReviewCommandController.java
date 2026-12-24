package com.labcqrs.javaspringcqrs.command.controller;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;

import com.labcqrs.javaspringcqrs.command.bus.CommandBus;
import com.labcqrs.javaspringcqrs.command.domain.dto.CreateReviewCommand;

import lombok.AllArgsConstructor;

@Controller
@RequestMapping("/api/v1/reviews")
@AllArgsConstructor
public class ReviewCommandController {

    final private CommandBus commandBus;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public void createReview(@RequestBody CreateReviewCommand command) {
        commandBus.execute(command);
    }

}

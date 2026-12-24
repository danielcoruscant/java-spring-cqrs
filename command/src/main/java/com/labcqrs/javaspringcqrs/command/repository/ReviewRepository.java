package com.labcqrs.javaspringcqrs.command.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.labcqrs.javaspringcqrs.command.domain.Review;

public interface ReviewRepository extends JpaRepository<Review, Integer> {

}

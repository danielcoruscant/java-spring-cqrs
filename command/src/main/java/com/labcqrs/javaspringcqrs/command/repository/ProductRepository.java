package com.labcqrs.javaspringcqrs.command.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.labcqrs.javaspringcqrs.command.domain.Product;

public interface ProductRepository extends JpaRepository<Product, Integer> {

}

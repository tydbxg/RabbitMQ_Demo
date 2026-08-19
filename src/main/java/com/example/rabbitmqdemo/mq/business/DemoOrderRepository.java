package com.example.rabbitmqdemo.mq.business;

import org.springframework.data.jpa.repository.JpaRepository;

public interface DemoOrderRepository extends JpaRepository<DemoOrder, Long> {

    boolean existsByMessageId(String messageId);
}

package com.example.rabbitmqdemo.mq.idempotent;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface ConsumeRecordRepository extends JpaRepository<ConsumeRecord, Long> {

    Optional<ConsumeRecord> findByMessageId(String messageId);

    boolean existsByMessageId(String messageId);
}

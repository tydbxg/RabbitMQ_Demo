package com.example.rabbitmqdemo.mq.idempotent;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.GeneratedValue;
import javax.persistence.GenerationType;
import javax.persistence.Id;
import javax.persistence.Table;
import javax.persistence.UniqueConstraint;
import java.time.LocalDateTime;

@Entity
@Table(name = "mq_consume_record", uniqueConstraints = {
        @UniqueConstraint(name = "uk_message_id", columnNames = "message_id")
})
public class ConsumeRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "message_id", nullable = false, length = 64)
    private String messageId;

    @Column(name = "business_id", nullable = false, length = 128)
    private String businessId;

    @Column(name = "consumed_at", nullable = false)
    private LocalDateTime consumedAt;

    public ConsumeRecord() {
    }

    public ConsumeRecord(String messageId, String businessId) {
        this.messageId = messageId;
        this.businessId = businessId;
        this.consumedAt = LocalDateTime.now();
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getBusinessId() {
        return businessId;
    }

    public void setBusinessId(String businessId) {
        this.businessId = businessId;
    }

    public LocalDateTime getConsumedAt() {
        return consumedAt;
    }

    public void setConsumedAt(LocalDateTime consumedAt) {
        this.consumedAt = consumedAt;
    }
}

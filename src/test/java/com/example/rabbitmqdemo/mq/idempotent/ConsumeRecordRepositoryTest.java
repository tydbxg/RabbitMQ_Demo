package com.example.rabbitmqdemo.mq.idempotent;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.assertTrue;

@DataJpaTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:mq_idempotent;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect"
})
class ConsumeRecordRepositoryTest {

    @Autowired
    private ConsumeRecordRepository consumeRecordRepository;

    @Test
    void uniqueMessageIdPersisted() {
        consumeRecordRepository.save(new ConsumeRecord("m-1", "b-1"));
        assertTrue(consumeRecordRepository.existsByMessageId("m-1"));
    }
}

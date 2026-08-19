package com.example.rabbitmqdemo.mq.support;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetryBackoffSupportTest {

    private RetryBackoffSupport support;

    @BeforeEach
    void setUp() {
        MqProperties properties = new MqProperties();
        properties.getRetry().setMaxAttempts(3);
        properties.getRetry().setDelaysMs("5000,30000,120000");
        support = new RetryBackoffSupport(properties);
    }

    @Test
    void canRetryUntilMaxAttempts() {
        assertTrue(support.canRetry(0));
        assertTrue(support.canRetry(1));
        assertTrue(support.canRetry(2));
        assertFalse(support.canRetry(3));
    }

    @Test
    void delayLadder() {
        assertEquals(5000L, support.delayMsForAttempt(0));
        assertEquals(30000L, support.delayMsForAttempt(1));
        assertEquals(120000L, support.delayMsForAttempt(2));
        assertEquals(120000L, support.delayMsForAttempt(99));
    }
}

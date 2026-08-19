package com.example.rabbitmqdemo.mq.support;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DelayTierSupportTest {

    private DelayTierSupport support;

    @BeforeEach
    void setUp() {
        MqProperties properties = new MqProperties();
        properties.getRetry().setDelaysMs("5000,30000,120000");
        properties.getQueue().setDelayPrefix("q.demo.delay");
        properties.getRoutingKey().setDelayPrefix("demo.delay");
        support = new DelayTierSupport(properties);
    }

    @Test
    void exactTierUnchanged() {
        assertEquals(5000L, support.resolveTierMs(5000L));
        assertEquals(30000L, support.resolveTierMs(30000L));
        assertEquals(120000L, support.resolveTierMs(120000L));
    }

    @Test
    void roundUpToNextTier() {
        assertEquals(5000L, support.resolveTierMs(1L));
        assertEquals(30000L, support.resolveTierMs(5001L));
        assertEquals(120000L, support.resolveTierMs(30001L));
    }

    @Test
    void rejectNonPositiveOrAboveMax() {
        assertThrows(IllegalArgumentException.class, () -> support.resolveTierMs(0L));
        assertThrows(IllegalArgumentException.class, () -> support.resolveTierMs(-1L));
        assertThrows(IllegalArgumentException.class, () -> support.resolveTierMs(120001L));
    }

    @Test
    void routingKeyAndQueueNameUseResolvedTier() {
        assertEquals("demo.delay.5000", support.routingKey(5000L));
        assertEquals("q.demo.delay.30000", support.queueName(30000L));
        assertEquals("demo.delay.30000", support.routingKey(7000L));
    }
}

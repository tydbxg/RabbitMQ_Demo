package com.example.rabbitmqdemo;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 仅加载配置 Bean，不依赖真实的 Rabbit/Redis/MySQL。
 * 完整链路请通过 docker compose + REST 演示接口手工验证。
 */
@SpringBootTest(classes = RabbitMqDemoApplicationTests.TestConfig.class)
@TestPropertySource(properties = {
        "mq.retry.max-attempts=3",
        "mq.retry.delays-ms=5000,30000,120000",
        "mq.confirm-timeout-ms=5000",
        "mq.queue-max-length=10000"
})
class RabbitMqDemoApplicationTests {

    @Configuration
    @EnableConfigurationProperties(MqProperties.class)
    static class TestConfig {
    }

    @Autowired
    private MqProperties mqProperties;

    @Test
    void mqPropertiesBind() {
        assertNotNull(mqProperties);
        assertEquals(3, mqProperties.getRetry().getMaxAttempts());
        assertEquals(10000L, mqProperties.getQueueMaxLength());
        assertEquals(3, mqProperties.getRetry().parseDelaysMs().length);
    }
}

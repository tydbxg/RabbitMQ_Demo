package com.example.rabbitmqdemo.mq.support;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.springframework.stereotype.Component;

import java.util.Arrays;

/**
 * TTL+DLX 延迟档位：请求延迟向上取整到已声明队列的 TTL，避免早于调用方预期投递。
 */
@Component
public class DelayTierSupport {

    private final MqProperties mqProperties;

    public DelayTierSupport(MqProperties mqProperties) {
        this.mqProperties = mqProperties;
    }

    /**
     * 不早于 {@code delayMs} 的最小已配置档位。
     */
    public long resolveTierMs(long delayMs) {
        if (delayMs <= 0) {
            throw new IllegalArgumentException("delayMs 必须大于 0");
        }
        long[] tiers = sortedTiers();
        for (int i = 0; i < tiers.length; i++) {
            if (tiers[i] >= delayMs) {
                return tiers[i];
            }
        }
        throw new IllegalArgumentException(
                "delayMs=" + delayMs + " 超过最大延迟档位 " + tiers[tiers.length - 1]
                        + "ms，请使用 mq.retry.delays-ms 中的档位");
    }

    public String routingKey(long delayMs) {
        return mqProperties.delayRoutingKey(resolveTierMs(delayMs));
    }

    public String queueName(long delayMs) {
        return mqProperties.delayQueueName(resolveTierMs(delayMs));
    }

    public long[] sortedTiers() {
        long[] delays = mqProperties.getRetry().parseDelaysMs();
        long[] copy = Arrays.copyOf(delays, delays.length);
        Arrays.sort(copy);
        return copy;
    }
}

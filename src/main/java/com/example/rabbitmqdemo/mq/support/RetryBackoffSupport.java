package com.example.rabbitmqdemo.mq.support;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.springframework.stereotype.Component;

@Component
public class RetryBackoffSupport {

    private final MqProperties mqProperties;

    public RetryBackoffSupport(MqProperties mqProperties) {
        this.mqProperties = mqProperties;
    }

    public boolean canRetry(int retryCount) {
        return retryCount < mqProperties.getRetry().getMaxAttempts();
    }

    /**
     * 在已失败 {@code retryCount} 次（递增前的 0 基次数）后，下一次重试应等待的毫秒数。
     */
    public long delayMsForAttempt(int retryCount) {
        long[] delays = mqProperties.getRetry().parseDelaysMs();
        int index = Math.min(retryCount, delays.length - 1);
        return delays[index];
    }

    public int maxAttempts() {
        return mqProperties.getRetry().getMaxAttempts();
    }
}

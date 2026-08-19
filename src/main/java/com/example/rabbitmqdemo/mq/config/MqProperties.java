package com.example.rabbitmqdemo.mq.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * MQ 拓扑与可靠性相关配置项。
 */
@ConfigurationProperties(prefix = "mq")
public class MqProperties {

    private final Exchange exchange = new Exchange();
    private final Queue queue = new Queue();
    private final RoutingKey routingKey = new RoutingKey();
    private final Consumer consumer = new Consumer();
    private final Retry retry = new Retry();
    private final Idempotent idempotent = new Idempotent();
    private long confirmTimeoutMs = 5000L;
    private long queueMaxLength = 10000L;

    public Exchange getExchange() {
        return exchange;
    }

    public Queue getQueue() {
        return queue;
    }

    public RoutingKey getRoutingKey() {
        return routingKey;
    }

    public Consumer getConsumer() {
        return consumer;
    }

    public Retry getRetry() {
        return retry;
    }

    public Idempotent getIdempotent() {
        return idempotent;
    }

    public long getConfirmTimeoutMs() {
        return confirmTimeoutMs;
    }

    public void setConfirmTimeoutMs(long confirmTimeoutMs) {
        this.confirmTimeoutMs = confirmTimeoutMs;
    }

    public long getQueueMaxLength() {
        return queueMaxLength;
    }

    public void setQueueMaxLength(long queueMaxLength) {
        this.queueMaxLength = queueMaxLength;
    }

    public static class Exchange {
        private String topic = "ex.demo.topic";
        private String delay = "ex.demo.delay";
        private String dlx = "ex.demo.dlx";

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public String getDelay() {
            return delay;
        }

        public void setDelay(String delay) {
            this.delay = delay;
        }

        public String getDlx() {
            return dlx;
        }

        public void setDlx(String dlx) {
            this.dlx = dlx;
        }
    }

    public String delayQueueName(long delayMs) {
        return queue.getDelayPrefix() + "." + delayMs;
    }

    public String delayRoutingKey(long delayMs) {
        return routingKey.getDelayPrefix() + "." + delayMs;
    }

    public static class Queue {
        private String biz = "q.demo.biz";
        private String dlq = "q.demo.dlq";
        private String delayPrefix = "q.demo.delay";

        public String getBiz() {
            return biz;
        }

        public void setBiz(String biz) {
            this.biz = biz;
        }

        public String getDlq() {
            return dlq;
        }

        public void setDlq(String dlq) {
            this.dlq = dlq;
        }

        public String getDelayPrefix() {
            return delayPrefix;
        }

        public void setDelayPrefix(String delayPrefix) {
            this.delayPrefix = delayPrefix;
        }
    }

    public static class RoutingKey {
        private String biz = "demo.event";
        private String dlq = "demo.dlq";
        private String delayPrefix = "demo.delay";

        public String getBiz() {
            return biz;
        }

        public void setBiz(String biz) {
            this.biz = biz;
        }

        public String getDlq() {
            return dlq;
        }

        public void setDlq(String dlq) {
            this.dlq = dlq;
        }

        public String getDelayPrefix() {
            return delayPrefix;
        }

        public void setDelayPrefix(String delayPrefix) {
            this.delayPrefix = delayPrefix;
        }
    }

    public static class Consumer {
        private int prefetch = 20;
        private int concurrency = 2;
        private int maxConcurrency = 8;

        public int getPrefetch() {
            return prefetch;
        }

        public void setPrefetch(int prefetch) {
            this.prefetch = prefetch;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public int getMaxConcurrency() {
            return maxConcurrency;
        }

        public void setMaxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
        }
    }

    public static class Retry {
        private int maxAttempts = 3;
        private String delaysMs = "5000,30000,120000";

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public String getDelaysMs() {
            return delaysMs;
        }

        public void setDelaysMs(String delaysMs) {
            this.delaysMs = delaysMs;
        }

        public long[] parseDelaysMs() {
            String[] parts = delaysMs.split(",");
            long[] delays = new long[parts.length];
            for (int i = 0; i < parts.length; i++) {
                delays[i] = Long.parseLong(parts[i].trim());
            }
            return delays;
        }
    }

    public static class Idempotent {
        private String redisKeyPrefix = "mq:idempotent:";
        /**
         * 处理中互斥锁 TTL（秒），不是最终消费记账。
         * 过短易并发双处理，过长崩溃后重投空转久；固定 TTL 无看门狗时须保证业务远短于此值。
         */
        private long redisTtlSeconds = 120L;

        public String getRedisKeyPrefix() {
            return redisKeyPrefix;
        }

        public void setRedisKeyPrefix(String redisKeyPrefix) {
            this.redisKeyPrefix = redisKeyPrefix;
        }

        public long getRedisTtlSeconds() {
            return redisTtlSeconds;
        }

        public void setRedisTtlSeconds(long redisTtlSeconds) {
            this.redisTtlSeconds = redisTtlSeconds;
        }
    }
}

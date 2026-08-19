package com.example.rabbitmqdemo.mq.consumer;

import com.example.rabbitmqdemo.mq.idempotent.IdempotentService;
import com.example.rabbitmqdemo.mq.model.DemoMessage;
import com.example.rabbitmqdemo.mq.producer.DemoMessageProducer;
import com.example.rabbitmqdemo.mq.support.RetryBackoffSupport;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * 手动 ACK 消费者：Redis+DB 幂等，失败后延迟退避重试，耗尽后进 DLQ。
 *
 * <p>不确定时回队列（抢锁失败、重投 Confirm 失败等），不 ACK 丢掉。
 * 业务失败仍走延迟重试 / 超限进 DLQ，成功发出后再 ACK 原消息。
 */
@Component
public class DemoMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(DemoMessageConsumer.class);

    private final IdempotentService idempotentService;
    private final DemoMessageProducer demoMessageProducer;
    private final RetryBackoffSupport retryBackoffSupport;

    public DemoMessageConsumer(IdempotentService idempotentService,
                               DemoMessageProducer demoMessageProducer,
                               RetryBackoffSupport retryBackoffSupport) {
        this.idempotentService = idempotentService;
        this.demoMessageProducer = demoMessageProducer;
        this.retryBackoffSupport = retryBackoffSupport;
    }

    @RabbitListener(queues = "${mq.queue.biz}")
    public void onBusinessMessage(@Payload DemoMessage message,
                                  Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        String messageId = message.getMessageId();
        log.info("收到业务消息: {}", message);
        boolean acquired = false;

        try {
            if (idempotentService.alreadyConsumed(messageId)) {
                log.info("消息已消费，跳过 messageId={}", messageId);
                channel.basicAck(deliveryTag, false);
                return;
            }

            if (!idempotentService.tryAcquire(messageId)) {
                // 可能是并发重复，也可能是进程崩溃后重投而锁未过期；ACK 会丢唯一副本
                log.warn("未抢到处理锁，回队列等待，messageId={}", messageId);
                channel.basicNack(deliveryTag, false, true);
                return;
            }
            // 锁为固定 TTL 互斥，非看门狗租约：处理超时后锁可能过期导致双消费；示例假定业务远短于 TTL。
            // 生产可用看门狗续期 + 带 token 的 release；见 IdempotentService#tryAcquire。
            acquired = true;

            try {
                processBusiness(message);
                idempotentService.markConsumed(messageId, message.getBusinessId());
                channel.basicAck(deliveryTag, false);
            } catch (Exception businessEx) {
                idempotentService.release(messageId);
                acquired = false;
                handleFailure(message, businessEx);
                // 已重投到延迟队列/DLQ 后再 ACK 原消息，避免立即 requeue 造成风暴。
                channel.basicAck(deliveryTag, false);
            }
        } catch (Exception ex) {
            // sendRetry/sendToDlq Confirm 失败、markConsumed 等：原消息回队，不丢
            if (acquired) {
                idempotentService.release(messageId);
            }
            log.error("消费端发生未预期异常，回队列，messageId={}", messageId, ex);
            channel.basicNack(deliveryTag, false, true);
        }
    }

    @RabbitListener(queues = "${mq.queue.dlq}")
    public void onDeadLetter(@Payload DemoMessage message,
                             Channel channel,
                             @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        log.error("死信队列收到消息，需要人工补偿: {}", message);
        // TODO 业务逻辑：告警、人工补偿、落失败表等
        channel.basicAck(deliveryTag, false);
    }

    private void processBusiness(DemoMessage message) {
        // 锁为固定 TTL，无看门狗续期：此处业务须远短于 mq.idempotent.redis-ttl-seconds，
        // 否则锁过期后其他消费者可再抢到并双消费。生产可用看门狗续期；见 IdempotentService#tryAcquire。
        if (message.isForceFail()) {
            throw new IllegalStateException("Forced failure for retry/DLQ demo, messageId=" + message.getMessageId());
        }
        // TODO 业务逻辑：按 businessId 做状态机校验与真正业务写入
        log.info("业务处理完成，messageId={}, businessId={}, payload={}",
                message.getMessageId(), message.getBusinessId(), message.getPayload());
    }

    /**
     * 处理业务失败：根据重试策略决定是延迟重试还是转入死信队列
     *
     * 策略：指数退避重试，达到最大次数后转 DLQ（死信队列）
     */
    private void handleFailure(DemoMessage message, Exception businessEx) {
        int retryCount = message.getRetryCount();
        if (retryBackoffSupport.canRetry(retryCount)) {
            long delayMs = retryBackoffSupport.delayMsForAttempt(retryCount);
            message.setRetryCount(retryCount + 1);
            log.warn("业务处理失败，将在 {}ms 后进行第 {}/{} 次重试，messageId={}, cause={}",
                    delayMs, message.getRetryCount(), retryBackoffSupport.maxAttempts(),
                    message.getMessageId(), businessEx.toString());
            demoMessageProducer.sendRetry(message, delayMs);
        } else {
            log.error("业务处理失败，已达 {} 次上限，转入死信队列，messageId={}",
                    retryBackoffSupport.maxAttempts(), message.getMessageId(), businessEx);
            demoMessageProducer.sendToDlq(message);
        }
    }
}

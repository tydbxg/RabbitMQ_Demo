package com.example.rabbitmqdemo.mq.producer;

import com.example.rabbitmqdemo.mq.business.DemoBusinessService;
import com.example.rabbitmqdemo.mq.config.MqProperties;
import com.example.rabbitmqdemo.mq.config.RabbitMqTopologyConfig;
import com.example.rabbitmqdemo.mq.model.DemoMessage;
import com.example.rabbitmqdemo.mq.outbox.TransactionMessageService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * 异步 Publisher Confirm 生产者（本模板默认方案）。
 *
 * <p>推荐：模拟业务与本地消息表同一事务提交，再异步 Confirm 投递。补偿只扫超过 Confirm
 * 超时仍为 PENDING 的记录。ack 且可路由后标 SENT；nack 保持 PENDING；不可路由标 MANUAL。
 *
 * <p>延迟 / 重试 / DLQ 仍走同步 Confirm：消费端需在 Broker 确认后再 ACK 原消息。
 */
@Service
public class DemoMessageProducer {

    private static final Logger log = LoggerFactory.getLogger(DemoMessageProducer.class);

    private final RabbitTemplate rabbitTemplate;
    private final MqProperties mqProperties;
    private final TransactionMessageService transactionMessageService;
    private final DemoBusinessService demoBusinessService;

    public DemoMessageProducer(RabbitTemplate rabbitTemplate,
                               MqProperties mqProperties,
                               TransactionMessageService transactionMessageService,
                               DemoBusinessService demoBusinessService) {
        this.rabbitTemplate = rabbitTemplate;
        this.mqProperties = mqProperties;
        this.transactionMessageService = transactionMessageService;
        this.demoBusinessService = demoBusinessService;
        this.rabbitTemplate.setReturnsCallback(this::onMessageReturned);
    }

    public DemoMessage send(DemoMessage message) {
        // 1. 补齐 messageId / businessId，保证投递与补偿记账使用同一身份
        prepareIds(message);
        String exchange = mqProperties.getExchange().getTopic();
        String routingKey = mqProperties.getRoutingKey().getBiz();
        // 2. 同一事务写模拟业务单 + 消息表并提交。已 SENT / MANUAL 则跳过。
        if (!demoBusinessService.completeBusinessAndSaveOutbox(message, exchange, routingKey)) {
            log.info("消息已投递成功，跳过重复发送，messageId={}", message.getMessageId());
            return message;
        }
        // 3. 异步 Confirm；ack 且可路由标 SENT，nack 保持 PENDING，不可路由标 MANUAL
        publishAsyncConfirm(exchange, routingKey, message, null, true);
        return message;
    }

    public DemoMessage sendDelay(DemoMessage message, long delayMs) {
        prepareIds(message);
        MessagePostProcessor delayHeader = msg -> {
            msg.getMessageProperties().setHeader(RabbitMqTopologyConfig.HEADER_X_DELAY, delayMs);
            msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            return msg;
        };
        publishWithConfirm(mqProperties.getExchange().getDelay(), mqProperties.getRoutingKey().getBiz(), message, delayHeader);
        return message;
    }

    /**
     * 失败退避重试时的内部重投（同样走延迟交换机）。
     */
    public void sendRetry(DemoMessage message, long delayMs) {
        MessagePostProcessor delayHeader = msg -> {
            msg.getMessageProperties().setHeader(RabbitMqTopologyConfig.HEADER_X_DELAY, delayMs);
            msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            return msg;
        };
        publishWithConfirm(mqProperties.getExchange().getDelay(), mqProperties.getRoutingKey().getBiz(), message, delayHeader);
    }

    public void sendToDlq(DemoMessage message) {
        publishWithConfirm(mqProperties.getExchange().getDlx(), mqProperties.getRoutingKey().getDlq(), message, null);
    }

    /**
     * 补偿任务重投：异步 Confirm，ack 后标 SENT；失败不再插入新行，由回调更新原记录。
     */
    public void republishForCompensate(DemoMessage message, String exchange, String routingKey, long delayMs) {
        MessagePostProcessor postProcessor = null;
        if (delayMs > 0) {
            postProcessor = msg -> {
                msg.getMessageProperties().setHeader(RabbitMqTopologyConfig.HEADER_X_DELAY, delayMs);
                msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                return msg;
            };
        }
        publishAsyncConfirm(exchange, routingKey, message, postProcessor, true);
    }

    private void publishAsyncConfirm(String exchange,
                                     String routingKey,
                                     DemoMessage message,
                                     MessagePostProcessor postProcessor,
                                     boolean markSentOnAck) {
        CorrelationData correlationData = new CorrelationData(message.getMessageId());
        MessagePostProcessor persistent = msg -> {
            msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            msg.getMessageProperties().setMessageId(message.getMessageId());
            if (postProcessor != null) {
                return postProcessor.postProcessMessage(msg);
            }
            return msg;
        };
        try {
            rabbitTemplate.convertAndSend(exchange, routingKey, message, persistent, correlationData);
            // Spring AMQP 2.4 的 getFuture() 返回 SettableListenableFuture，用 addCallback 而不是 CompletableFuture.whenComplete
            correlationData.getFuture().addCallback(
                    confirm -> handleAsyncConfirm(correlationData, confirm, message.getMessageId(), markSentOnAck),
                    ex -> {
                        transactionMessageService.markPublishFailed(message.getMessageId(), ex);
                        log.warn("Publisher Confirm 异步失败，messageId={}", message.getMessageId(), ex);
                    }
            );
        } catch (RuntimeException ex) {
            // convertAndSend 连接失败等：保持 PENDING，交给补偿任务重投
            transactionMessageService.markPublishFailed(message.getMessageId(), ex);
            throw ex;
        }
    }

    private void handleAsyncConfirm(CorrelationData correlationData,
                                    CorrelationData.Confirm confirm,
                                    String messageId,
                                    boolean markSentOnAck) {
        if (correlationData.getReturned() != null) {
            // 不可路由状态交给人工处理
            transactionMessageService.markManual(messageId, unroutableException(correlationData.getReturned()));
            return;
        }
        if (confirm != null && confirm.isAck()) {
            if (markSentOnAck) {
                transactionMessageService.markSent(messageId);
            }
            log.info("Publisher Confirm 异步已确认，messageId={}", messageId);
            return;
        }
        String reason = confirm == null ? "Confirm 结果为空" : confirm.getReason();
        transactionMessageService.markPublishFailed(
                messageId,
                new IllegalStateException("Publisher Confirm 未确认，原因=" + reason)
        );
    }

    private void onMessageReturned(ReturnedMessage returned) {
        String messageId = returned.getMessage().getMessageProperties().getMessageId();
        if (messageId == null || messageId.trim().isEmpty()) {
            log.warn("收到不可路由 Return，缺少 messageId, exchange={}, routingKey={}, replyText={}",
                    returned.getExchange(), returned.getRoutingKey(), returned.getReplyText());
            return;
        }
        transactionMessageService.markManual(messageId, unroutableException(returned));
    }

    private IllegalStateException unroutableException(ReturnedMessage returned) {
        return new IllegalStateException("消息不可路由，replyCode=" + returned.getReplyCode()
                + ", replyText=" + returned.getReplyText()
                + ", exchange=" + returned.getExchange()
                + ", routingKey=" + returned.getRoutingKey());
    }

    private void publishWithConfirm(String exchange, String routingKey, DemoMessage message, MessagePostProcessor postProcessor) {
        // 用 messageId 关联 Confirm 结果，便于失败时对账
        CorrelationData correlationData = new CorrelationData(message.getMessageId());
        MessagePostProcessor persistent = msg -> {
            // 持久化投递，Broker 重启后消息仍在
            msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            msg.getMessageProperties().setMessageId(message.getMessageId());
            if (postProcessor != null) {
                return postProcessor.postProcessMessage(msg);
            }
            return msg;
        };
        rabbitTemplate.convertAndSend(exchange, routingKey, message, persistent, correlationData);
        waitForConfirm(correlationData, message.getMessageId());
    }

    private void waitForConfirm(CorrelationData correlationData, String messageId) {
        try {
            CorrelationData.Confirm confirm = correlationData.getFuture()
                    .get(mqProperties.getConfirmTimeoutMs(), TimeUnit.MILLISECONDS);
            if (correlationData.getReturned() != null) {
                throw unroutableException(correlationData.getReturned());
            }
            if (confirm == null || !confirm.isAck()) {
                String reason = confirm == null ? "Confirm 结果为空" : confirm.getReason();
                // Broker 拒收（如队列 overflow=reject-publish）或 nack 时，作为生产回压信号抛出。
                throw new IllegalStateException("Publisher Confirm 未确认，messageId=" + messageId + "，原因=" + reason);
            }
            log.info("Publisher Confirm 已确认，messageId={}", messageId);
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Publisher Confirm 超时或失败，messageId=" + messageId, ex);
        }
    }

    private void prepareIds(DemoMessage message) {
        if (message.getMessageId() == null || message.getMessageId().trim().isEmpty()) {
            message.setMessageId(UUID.randomUUID().toString().replace("-", ""));
        }
        if (message.getBusinessId() == null || message.getBusinessId().trim().isEmpty()) {
            message.setBusinessId("biz-" + message.getMessageId());
        }
    }
}

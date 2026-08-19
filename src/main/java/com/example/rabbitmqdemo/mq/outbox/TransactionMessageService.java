package com.example.rabbitmqdemo.mq.outbox;

import com.example.rabbitmqdemo.mq.model.DemoMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * 本地事务消息表：与业务同一事务写入 PENDING，ack 且可路由后标 SENT。
 */
@Service
public class TransactionMessageService {

    private static final Logger log = LoggerFactory.getLogger(TransactionMessageService.class);

    private final TransactionMessageRepository transactionMessageRepository;

    public TransactionMessageService(TransactionMessageRepository transactionMessageRepository) {
        this.transactionMessageRepository = transactionMessageRepository;
    }

    public boolean alreadySent(String messageId) {
        return transactionMessageRepository.findByMessageId(messageId)
                .filter(record -> TransactionMessage.STATUS_SENT.equals(record.getStatus())
                        || TransactionMessage.STATUS_MANUAL.equals(record.getStatus()))
                .isPresent();
    }

    /**
     * 写入或更新 PENDING。加入调用方事务（与模拟业务同一事务），由调用方提交后再 Confirm。
     *
     * @return {@code false} 表示该 messageId 已 SENT 或 MANUAL，调用方应跳过投递
     */
    @Transactional
    public boolean savePending(DemoMessage message, String exchange, String routingKey, long delayMs) {
        LocalDateTime now = LocalDateTime.now();
        TransactionMessage record = transactionMessageRepository.findByMessageId(message.getMessageId())
                .orElseGet(TransactionMessage::new);
        if (record.getId() != null && (TransactionMessage.STATUS_SENT.equals(record.getStatus())
                || TransactionMessage.STATUS_MANUAL.equals(record.getStatus()))) {
            return false;
        }
        boolean isNew = record.getId() == null;
        record.setMessageId(message.getMessageId());
        record.setBusinessId(message.getBusinessId());
        record.setPayload(message.getPayload());
        record.setForceFail(message.isForceFail());
        record.setRetryCount(message.getRetryCount());
        record.setExchangeName(exchange);
        record.setRoutingKey(routingKey);
        record.setDelayMs(delayMs);
        record.setStatus(TransactionMessage.STATUS_PENDING);
        record.setLastError(null);
        record.setUpdatedAt(now);
        if (isNew) {
            record.setCreatedAt(now);
            record.setCompensateCount(0);
        }
        transactionMessageRepository.save(record);
        log.info("事务消息已落库待发送，messageId={}, businessId={}",
                message.getMessageId(), message.getBusinessId());
        return true;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markSent(String messageId) {
        int updated = transactionMessageRepository.markSentIfPending(messageId, LocalDateTime.now());
        if (updated > 0) {
            log.info("事务消息投递成功，messageId={}", messageId);
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markPublishFailed(String messageId, Throwable cause) {
        String lastError = cause == null ? null : cause.getMessage();
        int updated = transactionMessageRepository.updatePendingError(
                messageId, lastError, LocalDateTime.now());
        if (updated > 0) {
            log.warn("事务消息投递失败，保持 PENDING 待补偿，messageId={}, 原因={}", messageId, lastError);
        }
    }

    /**
     * 不可路由：仅 PENDING → MANUAL，已 SENT 不被 Return 回调覆盖。
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markManual(String messageId, Throwable cause) {
        String lastError = cause == null ? null : cause.getMessage();
        int updated = transactionMessageRepository.markManualIfPending(
                messageId, lastError, LocalDateTime.now());
        if (updated > 0) {
            log.error("事务消息不可路由，转入人工处理，messageId={}, 原因={}", messageId, lastError);
            // TODO 业务逻辑：告警、人工核对交换机/绑定后决定是否重投
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markCompensateFailed(String messageId, Throwable cause) {
        String lastError = cause == null ? null : cause.getMessage();
        int updated = transactionMessageRepository.markCompensateFailedIfPending(
                messageId, lastError, LocalDateTime.now());
        if (updated > 0) {
            log.error("事务消息补偿投递失败，messageId={}, 原因={}", messageId, lastError);
        }
    }

    /**
     * 待补偿：超过 Confirm 超时仍为 PENDING 的记录，避开仍在等 ack 的在途投递。
     */
    public List<TransactionMessage> findPending(long confirmTimeoutMs) {
        LocalDateTime dueBefore = LocalDateTime.now().minus(confirmTimeoutMs, ChronoUnit.MILLIS);
        return transactionMessageRepository.findTop50ByStatusAndUpdatedAtBeforeOrderByCreatedAtAsc(
                TransactionMessage.STATUS_PENDING, dueBefore);
    }

    public DemoMessage toDemoMessage(TransactionMessage record) {
        DemoMessage message = new DemoMessage();
        message.setMessageId(record.getMessageId());
        message.setBusinessId(record.getBusinessId());
        message.setPayload(record.getPayload());
        message.setForceFail(record.isForceFail());
        message.setRetryCount(record.getRetryCount());
        return message;
    }
}

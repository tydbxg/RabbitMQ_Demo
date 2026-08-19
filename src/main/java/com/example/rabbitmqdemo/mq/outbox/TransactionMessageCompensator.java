package com.example.rabbitmqdemo.mq.outbox;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import com.example.rabbitmqdemo.mq.model.DemoMessage;
import com.example.rabbitmqdemo.mq.producer.DemoMessageProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 扫描超过 Confirm 超时仍为 PENDING 的记录并重投。MANUAL（不可路由）不扫。
 * 重投走异步 Confirm，SENT 由 ack 回调标记。
 */
@Component
public class TransactionMessageCompensator {

    private static final Logger log = LoggerFactory.getLogger(TransactionMessageCompensator.class);

    private final TransactionMessageService transactionMessageService;
    private final DemoMessageProducer demoMessageProducer;
    private final MqProperties mqProperties;

    public TransactionMessageCompensator(TransactionMessageService transactionMessageService,
                                         DemoMessageProducer demoMessageProducer,
                                         MqProperties mqProperties) {
        this.transactionMessageService = transactionMessageService;
        this.demoMessageProducer = demoMessageProducer;
        this.mqProperties = mqProperties;
    }

    @Scheduled(fixedDelayString = "${mq.outbox.compensate-interval-ms:600000}")
    public void compensate() {
        // 示例代码 全部加载到内存中，数量大可以考虑分批次处理
        List<TransactionMessage> pending = transactionMessageService.findPending(
                mqProperties.getConfirmTimeoutMs());
        if (pending.isEmpty()) {
            return;
        }
        log.info("开始补偿事务消息，待处理条数={}", pending.size());
        for (TransactionMessage record : pending) {
            DemoMessage message = transactionMessageService.toDemoMessage(record);
            try {
                demoMessageProducer.republishForCompensate(message, record.getExchangeName(),
                        record.getRoutingKey(), record.getDelayMs());
            } catch (Exception ex) {
                transactionMessageService.markCompensateFailed(record.getMessageId(), ex);
            }
        }
    }
}

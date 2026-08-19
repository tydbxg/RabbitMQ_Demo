package com.example.rabbitmqdemo.mq.business;

import com.example.rabbitmqdemo.mq.model.DemoMessage;
import com.example.rabbitmqdemo.mq.outbox.TransactionMessageService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 模拟业务：业务单与本地消息表在同一事务中写入，方法返回即已提交。
 * Confirm 发送必须在本方法之外执行，避免消息发出后业务回滚。
 */
@Service
public class DemoBusinessService {

    private static final Logger log = LoggerFactory.getLogger(DemoBusinessService.class);

    private final DemoOrderRepository demoOrderRepository;
    private final TransactionMessageService transactionMessageService;

    public DemoBusinessService(DemoOrderRepository demoOrderRepository,
                               TransactionMessageService transactionMessageService) {
        this.demoOrderRepository = demoOrderRepository;
        this.transactionMessageService = transactionMessageService;
    }

    /**
     * @return {@code false} 表示该 messageId 已 SENT 或 MANUAL，调用方应跳过投递
     */
    @Transactional
    public boolean completeBusinessAndSaveOutbox(DemoMessage message, String exchange, String routingKey) {
        if (transactionMessageService.alreadySent(message.getMessageId())) {
            return false;
        }
        if (!demoOrderRepository.existsByMessageId(message.getMessageId())) {
            demoOrderRepository.save(new DemoOrder(
                    message.getMessageId(), message.getBusinessId(), message.getPayload()));
            log.info("模拟业务已落库，messageId={}, businessId={}",
                    message.getMessageId(), message.getBusinessId());
        }
        return transactionMessageService.savePending(message, exchange, routingKey, 0L);
    }
}

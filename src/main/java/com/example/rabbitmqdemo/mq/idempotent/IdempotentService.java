package com.example.rabbitmqdemo.mq.idempotent;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;

/**
 * 幂等：Redis SET NX 作处理中互斥 + DB messageId 唯一约束最终记账。
 *
 * <ul>
 *   <li>推荐：Redis 短 TTL 挡住并发重复；DB 唯一键作为最终真相</li>
 *   <li>备选-仅 Redis：快；TTL/宕机可能丢消费态</li>
 *   <li>备选-仅 DB：强；高并发下唯一索引争用更明显</li>
 *   <li>备选-内存 Set：仅适合单机演示；不抗重启、无法水平扩展</li>
 * </ul>
 */
@Service
public class IdempotentService {

    private final StringRedisTemplate stringRedisTemplate;
    private final ConsumeRecordRepository consumeRecordRepository;
    private final MqProperties mqProperties;

    public IdempotentService(StringRedisTemplate stringRedisTemplate,
                             ConsumeRecordRepository consumeRecordRepository,
                             MqProperties mqProperties) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.consumeRecordRepository = consumeRecordRepository;
        this.mqProperties = mqProperties;
    }

    public boolean alreadyConsumed(String messageId) {
        return consumeRecordRepository.existsByMessageId(messageId);
    }

    /**
     * 尝试获取处理中互斥锁。返回 {@code false} 表示其他消费者已持有锁或 key 未过期。
     * 最终是否已消费以 DB 为准，不依赖本锁的 TTL。
     *
     * <p>局限：固定 TTL，业务若跑得比 TTL 久，锁会先过期，其他消费者可再抢到并双消费。
     * 生产上可用看门狗（持锁期间定时续期，处理结束/崩溃后停续期）把有效租约拉长到业务完成；
     * {@link #release} 也应带持有者 token，只删自己的锁。本模板不实现看门狗，仅短 TTL 演示互斥。
     */
    public boolean tryAcquire(String messageId) {
        String key = key(messageId);
        Boolean ok = stringRedisTemplate.opsForValue().setIfAbsent(
                key,
                "1",
                mqProperties.getIdempotent().getRedisTtlSeconds(),
                TimeUnit.SECONDS);
        return Boolean.TRUE.equals(ok);
    }

    /**
     * 释放处理锁。当前按 key 直接删除，无持有者校验；若本实例锁已过期且他人已抢到，可能误删对方的锁。
     * 看门狗方案下应只删除匹配本实例 token 的 key。
     */
    public void release(String messageId) {
        stringRedisTemplate.delete(key(messageId));
    }

    /**
     * 落库最终消费标记。若唯一约束冲突（已处理过）则返回 false。
     */
    @Transactional
    public boolean markConsumed(String messageId, String businessId) {
        if (consumeRecordRepository.existsByMessageId(messageId)) {
            return false;
        }
        try {
            consumeRecordRepository.save(new ConsumeRecord(messageId, businessId));
            return true;
        } catch (DataIntegrityViolationException ex) {
            return false;
        }
    }

    private String key(String messageId) {
        return mqProperties.getIdempotent().getRedisKeyPrefix() + messageId;
    }
}

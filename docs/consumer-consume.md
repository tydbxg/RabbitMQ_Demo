# 消费机制（`DemoMessageConsumer.onBusinessMessage`）

只讲业务队列消费。DLQ 监听仅人工占位。

## 思路：先幂等再处理，失败延迟重试，不确定则回队

1. 建消费记录表（`messageId` 唯一），作为已消费的最终真相
2. Redis SET NX 作处理中互斥；业务成功后写消费记录，再 ACK
3. 业务失败：TTL 档位队列退避重试，次数用尽进 DLQ；重投 Confirm 成功后再 ACK 原消息
4. 抢锁失败、重投失败等：`nack(requeue=true)` 回队，不 ACK 丢掉

## 保证什么

- **不丢**：未确认消费成功前不 ACK；重投失败则回队
- **可重复**：同一 `messageId` 可能被投递多次，靠 Redis 互斥 + DB 唯一键去重
- **失败可恢复**：有限次延迟重试后进 DLQ，避免立即 requeue 打满 CPU

## 流程

```
收到消息
    │
    ▼
DB 已有消费记录？ ──是──► ACK（跳过）
    │否
    ▼
Redis 抢处理锁？ ──否──► nack 回队
    │是
    ▼
processBusiness
    ├─ 成功 → 写消费记录 → ACK
    └─ 业务失败 → 释放锁
            ├─ 未超限 → sendRetry（延迟）Confirm 成功 → ACK 原消息
            ├─ 已超限 → sendToDlq Confirm 成功 → ACK 原消息
            └─ 重投 Confirm 失败等 → nack 回队
```

## 关键类

| 类 | 职责 |
|---|---|
| `DemoMessageConsumer` | 编排：幂等 → 业务 → ACK / 失败重投 |
| `IdempotentService` | Redis 处理锁 + DB 消费记账 |
| `RetryBackoffSupport` | 重试次数与延迟档位 |
| `DemoMessageProducer.sendRetry` / `sendToDlq` | 同步 Confirm 重投 |

入口：消费 `q.demo.biz`；演示失败可用 `POST /api/demo/send-fail`。

## 调用约定

- 幂等键是投递级 `messageId`；业务状态机用 `businessId`
- 业务须远短于 Redis 锁 TTL（默认 120s）；固定 TTL 无看门狗，过长会双消费
- 不要在业务失败时 `nack requeue` 原消息；先延迟重投再 ACK

## 不是 bug

处理成功但 ACK 前崩溃、锁过期后双消费窗口、抢锁失败短暂空转，都会造成重复消费。靠 DB `messageId` 唯一 + 业务幂等收口。生产可用看门狗续期 + 带 token 的 `release`。

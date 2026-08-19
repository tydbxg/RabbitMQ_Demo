# 发送机制（`DemoMessageProducer.send` / `sendDelay`）

普通发送与延迟发送走同一套：先落库再异步 Confirm。消费端重试 / DLQ 不走这条链路。

## 保证什么

- **不丢**：业务成功则消息表一定有记录；Confirm 失败或进程崩溃，补偿会重投。
- **可重复**：同一 `messageId` 可能被投递多次，消费端必须幂等。
- **不脏发**：业务回滚时消息表一起回滚，不会发出去。

## 流程

```
prepareIds
    │
    ▼
同一 DB 事务（提交后才往下）
  demo_order          ← 模拟业务
  mq_transaction_message PENDING
    │
    ▼
异步 Publisher Confirm（立即返回）
    ├─ ack 且可路由 → 标 SENT
    ├─ nack / 发送失败 → 保持 PENDING，超时后定时重投
    └─ 不可路由（Return）→ 标 MANUAL，不再自动重投
```

已 SENT / MANUAL 的 `messageId` 直接返回，不再写库、不再发送。补偿只扫超过 Confirm 超时仍为 PENDING 的记录，避开仍在等 ack 的在途投递。

状态只允许 `PENDING → SENT`、`PENDING → MANUAL`：乱序 Confirm/Return 不能把终态改回去。

## 关键类

| 类 | 职责 |
|---|---|
| `DemoMessageProducer.send` / `sendDelay` | 编排：先落库，再异步 Confirm；延迟发送投 TTL 档位队列（routing key `demo.delay.{ttl}`） |
| `DemoBusinessService` | 业务单 + 消息表同一事务 |
| `TransactionMessageService` | PENDING / SENT / MANUAL |
| `TransactionMessageCompensator` | 每 10s 扫超时 PENDING 重投 |

入口：`POST /api/demo/send`；延迟：`POST /api/demo/send-delay`（`delayMs` 向上取整到 5s/30s/2m）。

延迟消息立即进入 `q.demo.delay.{ttl}`，到期经 DLX 转到 `ex.demo.topic` / `q.demo.biz`。入队当下即可 mandatory，ack 且可路由标 SENT。

## 调用约定

- 重试必须带**同一个** `messageId`。换新 ID = 新业务。
- Confirm 失败时 HTTP 可能已返回成功，nack 保持 PENDING 由补偿重投；不可路由进 MANUAL，不要换新 ID 重发。
- 不要把 `publishAsyncConfirm` 放进业务事务里。先提交，再发 MQ。

## 不是 bug

Confirm 超时但 Broker 已收下、ack 后进程未标 SENT、超时后补偿重投，都会造成重复投递。靠消费端 `messageId` 去重。

# Enterprise RabbitMQ Template

Spring Boot 2.6 + Java 8 可落地模板：消息可靠投递、延迟消息、幂等、防堆积、失败退避进 DLQ。业务处理用 `// TODO 业务逻辑` 占位。

发送机制见 [docs/producer-send.md](docs/producer-send.md)。消费机制见 [docs/consumer-consume.md](docs/consumer-consume.md)。

## 快速启动

可以参考 docker-compose.yml 启动 mysql、redis、rabbitmq，然后启动应用。

默认 `spring.profiles.active=local`，连接：

| 组件 | 地址 |
|------|------|
| 应用 | http://localhost:8081 |
| RabbitMQ AMQP | localhost:25672 |
| RabbitMQ 管理台 | http://localhost:25673 (guest/guest) |
| Redis | localhost:16379 |
| MySQL | localhost:13306 / `rabbitmq_demo` (root/root) |

生产使用 `--spring.profiles.active=prod`，并通过环境变量覆盖占位配置（见 `application-prod.properties`）。

**前置**：延迟用 TTL+DLX 档位队列，不需要 delayed 插件。若 Broker 上已有类型为 `x-delayed-message` 的 `ex.demo.delay`，先在管理台删掉再重启应用。

## 演示接口

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/demo/send` | 普通发送（异步 Confirm） |
| POST | `/api/demo/send-delay?delayMs=5000` | 延迟发送（TTL 档位队列，先落库，异步 Confirm） |
| POST | `/api/demo/send-fail` | 强制失败，观察 5s/30s/2m 重试后进 DLQ |
| POST | `/api/demo/send-duplicate` | 同一 `messageId` 发两次，测幂等 |

请求体可选 JSON：

```json
{
  "messageId": "可选，不传则自动生成",
  "businessId": "可选业务键",
  "payload": "hello"
}
```

## 默认方案 vs 常见备选

| 能力 | 本模板默认 | 备选（注释/文档说明，未作为第二套代码） | 优势 / 问题 |
|------|------------|------------------------------------------|-------------|
| 消息不丢 | 业务与消息表同一事务 + 持久化 + Quorum + 异步 Confirm + 手动 ACK | 同步 Confirm；仅 Classic 持久化；事务通道 | 业务回滚则消息表一起回滚；提交后再异步 Confirm，崩溃可由补偿重投；同步 Confirm 回压更直观但吞吐较低；Classic 单机简单、集群 HA 弱于 Quorum；事务通道过重 |
| 延迟消息 | TTL+DLX 固定档位（5s/30s/2m） | delayed 插件；DB 扫库 | 免插件且 mandatory 语义正确；档位死、不能任意延迟；插件任意延迟但挂起时会误报 NO_ROUTE；扫库可审计/可取消但有调度与 DB 成本 |
| 幂等 / 重复消费 | Redis SET NX + DB `message_id` 唯一 | 仅 Redis；仅 DB；内存 Set | 默认兼顾洪峰与最终正确；仅 Redis 怕过期/宕机；仅 DB 争用更明显；内存不可扩展 |
| 防堆积 | prefetch/并发 + `x-max-length`/`reject-publish` + Confirm 回压 | 只扩容；只限长；前置限流中台 | 组合护 Broker 并可回压；只扩容挡不住失控生产；只限长易直接拒消息 |
| 消费失败 | 最多 3 次（5s/30s/2m）→ DLQ | 立即 requeue；失败即 DLQ | 默认可恢复且不忙等；requeue 易打满 CPU；失败即 DLQ 自动恢复差 |

## 能力边界

- MQ 保证的是**投递与消费骨架**，不能替代业务事务。
- `messageId`：投递级去重；`businessId`：留给业务状态机做业务幂等。
- 队列满触发 `reject-publish` 时，异步 Confirm 会 nack，记录回 PENDING，补偿任务会重投。不可路由（Return）标 `MANUAL`，不再自动重投。调用方重试须带同一 `messageId`。

## 包结构

```
com.example.rabbitmqdemo.mq
  config / model / business / producer / consumer / idempotent / outbox / web / support
```

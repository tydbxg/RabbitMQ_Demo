package com.example.rabbitmqdemo.mq.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

/**
 * 企业级 MQ 拓扑声明（本模板推荐默认实现）。
 *
 * <p>消息不丢：
 * <ul>
 *   <li>推荐：本地消息表先落库 + 持久化交换机 + Quorum 队列 + 持久化消息 + 异步 Confirm + 手动 ACK</li>
 *   <li>备选-同步 Confirm：调用方等待 Broker ack，回压更直观，吞吐低于异步</li>
 *   <li>备选-仅 Classic 持久化队列：单机资料多、运维简单；集群高可用弱于 Quorum</li>
 *   <li>备选-事务通道：语义重、吞吐差，企业几乎不用</li>
 * </ul>
 *
 * <p>延迟消息：
 * <ul>
 *   <li>推荐：TTL + DLX 固定档位队列（无需插件，mandatory 在入队当下有效）</li>
 *   <li>备选-delayed 插件：任意延迟更干净，但挂起时 mandatory 会误报 NO_ROUTE</li>
 *   <li>备选-DB 扫库调度：可审计/可取消；存在调度延迟与 DB 压力</li>
 * </ul>
 *
 * <p>防堆积：
 * <ul>
 *   <li>推荐：prefetch/并发 + x-max-length + overflow=reject-publish + Confirm 回压</li>
 *   <li>备选-只扩消费端：吞吐可升，挡不住失控生产压垮 Broker</li>
 *   <li>备选-只设 max-length：能护 Broker，但易直接拒消息，调用方需降级/重试</li>
 * </ul>
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
public class RabbitMqTopologyConfig {

    private final MqProperties mqProperties;

    public RabbitMqTopologyConfig(MqProperties mqProperties) {
        this.mqProperties = mqProperties;
    }

    @Bean
    public TopicExchange businessTopicExchange() {
        return new TopicExchange(mqProperties.getExchange().getTopic(), true, false);
    }

    /**
     * 延迟交换机（direct）。按档位 routing key 投到对应 TTL 队列，到期经 DLX 进业务交换机。
     */
    @Bean
    public DirectExchange delayExchange() {
        return new DirectExchange(mqProperties.getExchange().getDelay(), true, false);
    }

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(mqProperties.getExchange().getDlx(), true, false);
    }

    @Bean
    public Queue businessQueue() {
        return QueueBuilder.durable(mqProperties.getQueue().getBiz())
                .withArgument("x-queue-type", "quorum")
                .withArgument("x-max-length", mqProperties.getQueueMaxLength())
                .withArgument("x-overflow", "reject-publish")
                .build();
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(mqProperties.getQueue().getDlq())
                .withArgument("x-queue-type", "quorum")
                .build();
    }

    /**
     * 每档一条延迟队列：队列 TTL 到期后死信到业务 topic，routing key 仍为业务键。
     * 一档一队，避免单队列 per-message TTL 的队头阻塞。
     */
    @Bean
    public Declarables delayQueueTopology(DirectExchange delayExchange) {
        List<Declarable> declarables = new ArrayList<Declarable>();
        long[] tiers = mqProperties.getRetry().parseDelaysMs();
        for (int i = 0; i < tiers.length; i++) {
            long delayMs = tiers[i];
            Queue delayQueue = QueueBuilder.durable(mqProperties.delayQueueName(delayMs))
                    .withArgument("x-queue-type", "quorum")
                    .withArgument("x-message-ttl", delayMs)
                    .withArgument("x-dead-letter-exchange", mqProperties.getExchange().getTopic())
                    .withArgument("x-dead-letter-routing-key", mqProperties.getRoutingKey().getBiz())
                    .withArgument("x-max-length", mqProperties.getQueueMaxLength())
                    .withArgument("x-overflow", "reject-publish")
                    .build();
            Binding delayBinding = BindingBuilder.bind(delayQueue)
                    .to(delayExchange)
                    .with(mqProperties.delayRoutingKey(delayMs));
            declarables.add(delayQueue);
            declarables.add(delayBinding);
        }
        return new Declarables(declarables);
    }

    @Bean
    public Binding businessTopicBinding(Queue businessQueue, TopicExchange businessTopicExchange) {
        return BindingBuilder.bind(businessQueue)
                .to(businessTopicExchange)
                .with(mqProperties.getRoutingKey().getBiz());
    }

    @Bean
    public Binding deadLetterBinding(Queue deadLetterQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadLetterQueue)
                .to(deadLetterExchange)
                .with(mqProperties.getRoutingKey().getDlq());
    }

    @Bean
    public MessageConverter jackson2JsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory, MessageConverter messageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        template.setMandatory(true);
        // 业务发送与补偿走 CorrelationData Future 的异步回调；重试/DLQ 仍同步等待。
        return template;
    }
}

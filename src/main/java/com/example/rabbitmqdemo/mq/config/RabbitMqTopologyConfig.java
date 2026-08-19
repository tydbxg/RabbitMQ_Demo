package com.example.rabbitmqdemo.mq.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.CustomExchange;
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

import java.util.HashMap;
import java.util.Map;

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
 *   <li>推荐：rabbitmq_delayed_message_exchange 插件</li>
 *   <li>备选-TTL + DLX：无需插件，但延迟档位通常固定</li>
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

    public static final String HEADER_X_DELAY = "x-delay";

    private final MqProperties mqProperties;

    public RabbitMqTopologyConfig(MqProperties mqProperties) {
        this.mqProperties = mqProperties;
    }

    @Bean
    public TopicExchange businessTopicExchange() {
        return new TopicExchange(mqProperties.getExchange().getTopic(), true, false);
    }

    /**
     * 延迟交换机（插件类型 {@code x-delayed-message}）。
     * {@code x-delayed-type=topic}，延迟/重试消息可复用业务 routing key。
     */
    @Bean
    public CustomExchange delayExchange() {
        Map<String, Object> args = new HashMap<String, Object>();
        args.put("x-delayed-type", "topic");
        return new CustomExchange(mqProperties.getExchange().getDelay(), "x-delayed-message", true, false, args);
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

    @Bean
    public Binding businessTopicBinding(Queue businessQueue, TopicExchange businessTopicExchange) {
        return BindingBuilder.bind(businessQueue)
                .to(businessTopicExchange)
                .with(mqProperties.getRoutingKey().getBiz());
    }

    @Bean
    public Binding businessDelayBinding(Queue businessQueue, CustomExchange delayExchange) {
        return BindingBuilder.bind(businessQueue)
                .to(delayExchange)
                .with(mqProperties.getRoutingKey().getBiz())
                .noargs();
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
        // 业务发送与补偿走 CorrelationData Future 的异步 whenComplete；延迟/重试/DLQ 仍同步等待。
        return template;
    }
}

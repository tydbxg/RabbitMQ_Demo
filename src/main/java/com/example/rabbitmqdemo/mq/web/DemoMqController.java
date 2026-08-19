package com.example.rabbitmqdemo.mq.web;

import com.example.rabbitmqdemo.mq.model.DemoMessage;
import com.example.rabbitmqdemo.mq.producer.DemoMessageProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/demo")
public class DemoMqController {

    private final DemoMessageProducer demoMessageProducer;

    public DemoMqController(DemoMessageProducer demoMessageProducer) {
        this.demoMessageProducer = demoMessageProducer;
    }

    /**
     * 普通发送（异步 Publisher Confirm，落库后立即返回，ack 回调标 SENT）。
     */
    @PostMapping("/send")
    public ResponseEntity<Map<String, Object>> send(@RequestBody(required = false) DemoMessage body) {
        DemoMessage message = body == null ? new DemoMessage() : body;
        if (message.getPayload() == null) {
            message.setPayload("hello");
        }
        DemoMessage sent = demoMessageProducer.send(message);
        return ResponseEntity.ok(result(sent, "sent"));
    }

    /**
     * 延迟发送：先落库再异步 Confirm；消息进入 TTL 档位队列，到期经 DLX 进业务队列。
     * {@code delayMs} 向上取整到 {@code mq.retry.delays-ms}（默认 5s/30s/2m）。
     */
    @PostMapping("/send-delay")
    public ResponseEntity<Map<String, Object>> sendDelay(@RequestBody(required = false) DemoMessage body,
                                                         @RequestParam(defaultValue = "5000") long delayMs) {
        DemoMessage message = body == null ? new DemoMessage() : body;
        if (message.getPayload() == null) {
            message.setPayload("delayed-hello");
        }
        DemoMessage sent = demoMessageProducer.sendDelay(message, delayMs);
        Map<String, Object> resp = result(sent, "delayed");
        resp.put("delayMs", delayMs);
        return ResponseEntity.ok(resp);
    }

    /**
     * 强制业务失败，观察 5s/30s/2m 退避重试后进入 DLQ。
     */
    @PostMapping("/send-fail")
    public ResponseEntity<Map<String, Object>> sendFail(@RequestBody(required = false) DemoMessage body) {
        DemoMessage message = body == null ? new DemoMessage() : body;
        message.setForceFail(true);
        if (message.getPayload() == null) {
            message.setPayload("force-fail");
        }
        DemoMessage sent = demoMessageProducer.send(message);
        return ResponseEntity.ok(result(sent, "sent-force-fail"));
    }

    /**
     * 使用相同 messageId 连续发送两次，用于验证幂等。
     */
    @PostMapping("/send-duplicate")
    public ResponseEntity<Map<String, Object>> sendDuplicate(@RequestBody(required = false) DemoMessage body) {
        DemoMessage message = body == null ? new DemoMessage() : body;
        if (message.getMessageId() == null || message.getMessageId().trim().isEmpty()) {
            message.setMessageId(UUID.randomUUID().toString().replace("-", ""));
        }
        if (message.getBusinessId() == null || message.getBusinessId().trim().isEmpty()) {
            message.setBusinessId("biz-dup-" + message.getMessageId());
        }
        if (message.getPayload() == null) {
            message.setPayload("duplicate-demo");
        }
        DemoMessage first = demoMessageProducer.send(message);

        DemoMessage second = new DemoMessage();
        second.setMessageId(first.getMessageId());
        second.setBusinessId(first.getBusinessId());
        second.setPayload(first.getPayload());
        demoMessageProducer.send(second);

        Map<String, Object> resp = result(first, "sent-twice-same-messageId");
        resp.put("hint", "第二次投递应由 Redis/DB 幂等跳过");
        return ResponseEntity.ok(resp);
    }

    private Map<String, Object> result(DemoMessage message, String status) {
        Map<String, Object> map = new HashMap<String, Object>();
        map.put("status", status);
        map.put("messageId", message.getMessageId());
        map.put("businessId", message.getBusinessId());
        map.put("payload", message.getPayload());
        map.put("forceFail", message.isForceFail());
        return map;
    }
}

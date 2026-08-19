package com.example.rabbitmqdemo.mq.model;

import java.io.Serializable;

/**
 * 演示消息契约。
 * <p>
 * {@code messageId}：投递级幂等（同一条 MQ 消息被重复投递时去重）。<br>
 * {@code businessId}：业务级幂等键，留给 // TODO 业务逻辑 / 状态机校验。
 */
public class DemoMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    private String messageId;
    private String businessId;
    private String payload;
    /** 当前已失败重试次数（0 表示首次投递）。 */
    private int retryCount;
    /** 为 true 时消费端故意抛错，用于演示重试 -> DLQ。 */
    private boolean forceFail;

    public DemoMessage() {
    }

    public DemoMessage(String messageId, String businessId, String payload) {
        this.messageId = messageId;
        this.businessId = businessId;
        this.payload = payload;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getBusinessId() {
        return businessId;
    }

    public void setBusinessId(String businessId) {
        this.businessId = businessId;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(int retryCount) {
        this.retryCount = retryCount;
    }

    public boolean isForceFail() {
        return forceFail;
    }

    public void setForceFail(boolean forceFail) {
        this.forceFail = forceFail;
    }

    @Override
    public String toString() {
        return "DemoMessage{messageId='" + messageId + "', businessId='" + businessId
                + "', retryCount=" + retryCount + ", forceFail=" + forceFail + ", payload='" + payload + "'}";
    }
}

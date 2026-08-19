package com.example.rabbitmqdemo.mq.idempotent;

import com.example.rabbitmqdemo.mq.config.MqProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotentServiceTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;
    @Mock
    private ConsumeRecordRepository consumeRecordRepository;

    private IdempotentService idempotentService;

    @BeforeEach
    void setUp() {
        MqProperties properties = new MqProperties();
        properties.getIdempotent().setRedisKeyPrefix("mq:idempotent:");
        properties.getIdempotent().setRedisTtlSeconds(120L);
        lenient().when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        idempotentService = new IdempotentService(stringRedisTemplate, consumeRecordRepository, properties);
    }

    @Test
    void tryAcquireUsesSetIfAbsent() {
        when(valueOperations.setIfAbsent(anyString(), eq("1"), anyLong(), eq(TimeUnit.SECONDS))).thenReturn(true);

        assertTrue(idempotentService.tryAcquire("mid-1"));

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(valueOperations).setIfAbsent(keyCaptor.capture(), eq("1"), eq(120L), eq(TimeUnit.SECONDS));
        assertEquals("mq:idempotent:mid-1", keyCaptor.getValue());
    }

    @Test
    void markConsumedReturnsFalseWhenExists() {
        when(consumeRecordRepository.existsByMessageId("mid-1")).thenReturn(true);
        assertFalse(idempotentService.markConsumed("mid-1", "biz-1"));
    }

    @Test
    void markConsumedSavesWhenNew() {
        when(consumeRecordRepository.existsByMessageId("mid-2")).thenReturn(false);
        when(consumeRecordRepository.save(any(ConsumeRecord.class))).thenAnswer(invocation -> invocation.getArgument(0));

        assertTrue(idempotentService.markConsumed("mid-2", "biz-2"));
        verify(consumeRecordRepository).save(any(ConsumeRecord.class));
    }
}

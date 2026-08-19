package com.example.rabbitmqdemo.mq.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface TransactionMessageRepository extends JpaRepository<TransactionMessage, Long> {

    Optional<TransactionMessage> findByMessageId(String messageId);

    List<TransactionMessage> findTop50ByStatusAndUpdatedAtBeforeOrderByCreatedAtAsc(
            String status, LocalDateTime updatedAtBefore);

    @Modifying(clearAutomatically = true)
    @Query("update TransactionMessage t set t.status = 'SENT', t.lastError = null, t.updatedAt = :updatedAt "
            + "where t.messageId = :messageId and t.status = 'PENDING'")
    int markSentIfPending(@Param("messageId") String messageId, @Param("updatedAt") LocalDateTime updatedAt);

    @Modifying(clearAutomatically = true)
    @Query("update TransactionMessage t set t.status = 'MANUAL', t.lastError = :lastError, t.updatedAt = :updatedAt "
            + "where t.messageId = :messageId and t.status = 'PENDING'")
    int markManualIfPending(@Param("messageId") String messageId,
                            @Param("lastError") String lastError,
                            @Param("updatedAt") LocalDateTime updatedAt);

    @Modifying(clearAutomatically = true)
    @Query("update TransactionMessage t set t.lastError = :lastError, t.updatedAt = :updatedAt "
            + "where t.messageId = :messageId and t.status = 'PENDING'")
    int updatePendingError(@Param("messageId") String messageId,
                           @Param("lastError") String lastError,
                           @Param("updatedAt") LocalDateTime updatedAt);

    @Modifying(clearAutomatically = true)
    @Query("update TransactionMessage t set t.compensateCount = t.compensateCount + 1, "
            + "t.lastError = :lastError, t.updatedAt = :updatedAt "
            + "where t.messageId = :messageId and t.status = 'PENDING'")
    int markCompensateFailedIfPending(@Param("messageId") String messageId,
                                      @Param("lastError") String lastError,
                                      @Param("updatedAt") LocalDateTime updatedAt);
}

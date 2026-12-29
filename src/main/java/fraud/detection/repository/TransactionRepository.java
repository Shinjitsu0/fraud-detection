package fraud.detection.repository;

import fraud.detection.model.Transaction;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public interface TransactionRepository extends JpaRepository<Transaction, UUID> {

    Logger log = LoggerFactory.getLogger(TransactionRepository.class);

    /* Выборки для GET-эндпоинтов: свежие операции сверху, постранично. */

    List<Transaction> findAllByOrderByTimestampDesc(Pageable pageable);

    List<Transaction> findByStatusOrderByTimestampDesc(Transaction.Status status, Pageable pageable);

    List<Transaction> findByUserIdOrderByTimestampDesc(Long userId, Pageable pageable);

    List<Transaction> findByUserIdAndStatusOrderByTimestampDesc(
            Long userId, Transaction.Status status, Pageable pageable);

    @Modifying
    @Query("UPDATE Transaction t SET t.status = :status WHERE t.userId = :userId")
    int updateStatusByUserId(@Param("userId") Long userId, @Param("status") Transaction.Status status);

    @Modifying
    @Query("UPDATE Transaction t SET t.status = :status WHERE t.userId = :userId AND t.timestamp >= :start AND t.timestamp <= :end")
    int updateStatusByUserIdAndTimeRange(
            @Param("userId") Long userId,
            @Param("status") Transaction.Status status,
            @Param("start") Instant start,
            @Param("end") Instant end);

    @Transactional
    default void markSuspicious(Long userId) {
        int updated = updateStatusByUserId(userId, Transaction.Status.SUSPICIOUS);
        log.info("Updated {} records for user {}", updated, userId);
    }

    @Transactional
    default void markSuspiciousInWindow(Long userId, Instant start, Instant end) {
        int updated = updateStatusByUserIdAndTimeRange(userId, Transaction.Status.SUSPICIOUS, start, end);
        log.info("Updated {} records for user {} in window [{} .. {}]", updated, userId, start, end);
    }
}

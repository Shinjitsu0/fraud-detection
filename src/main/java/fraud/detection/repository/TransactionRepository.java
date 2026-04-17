package fraud.detection.repository;

import fraud.detection.model.Transaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Repository
public interface TransactionRepository extends JpaRepository<Transaction, UUID> {
    @Modifying
    @Query("UPDATE Transaction t SET t.status = :status WHERE t.userId = :userId")
    int updateStatusByUserId(@Param("userId") Long userId, @Param("status") Transaction.Status status);

    @Transactional
    default void markSuspicious(Long userId) {
        int updated = updateStatusByUserId(userId, Transaction.Status.SUSPICIOUS);
        System.out.println("Updated " + updated + " records for user " + userId);
    }
}

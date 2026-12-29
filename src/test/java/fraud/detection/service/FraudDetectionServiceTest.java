package fraud.detection.service;

import fraud.detection.model.Transaction;
import fraud.detection.model.TransactionStats;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FraudDetectionServiceTest {

    @Test
    void testMaxAmountFraud() {
        TransactionStats stats = new TransactionStats();
        stats = stats.update(createTransaction(6000.0));

        boolean isFraud = stats.getMaxAmount() > 5000;
        assertThat(isFraud).isTrue();
    }

    @Test
    void testHighAverageFraud() {
        TransactionStats stats = new TransactionStats();
        stats = stats.update(createTransaction(2500.0));
        stats = stats.update(createTransaction(2500.0));
        stats = stats.update(createTransaction(2500.0));

        boolean isFraud = stats.getCount() >= 3 && stats.getAverageAmount() > 2000;
        assertThat(isFraud).isTrue();
    }

    @Test
    void testNoFraud() {
        TransactionStats stats = new TransactionStats();
        stats = stats.update(createTransaction(100.0));
        stats = stats.update(createTransaction(200.0));
        stats = stats.update(createTransaction(150.0));

        boolean isFraud = stats.getMaxAmount() > 5000 ||
                (stats.getCount() >= 3 && stats.getAverageAmount() > 2000);
        assertThat(isFraud).isFalse();
    }

    private Transaction createTransaction(double amount) {
        return new Transaction(amount, "USD", 1L);
    }
}
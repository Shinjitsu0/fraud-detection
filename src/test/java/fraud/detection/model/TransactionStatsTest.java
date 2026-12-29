package fraud.detection.model;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class TransactionStatsTest {

    @Test
    void shouldUpdateStatsCorrectly() {
        TransactionStats stats = new TransactionStats();
        Transaction tx1 = new Transaction(100.0, "USD", 1L);
        Transaction tx2 = new Transaction(300.0, "USD", 1L);

        stats = stats.update(tx1);
        stats = stats.update(tx2);

        assertThat(stats.getCount()).isEqualTo(2);
        assertThat(stats.getTotalAmount()).isEqualTo(400.0);
        assertThat(stats.getAverageAmount()).isEqualTo(200.0);
        assertThat(stats.getMaxAmount()).isEqualTo(300.0);
    }
}

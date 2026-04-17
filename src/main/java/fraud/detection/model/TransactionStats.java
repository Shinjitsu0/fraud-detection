package fraud.detection.model;
import lombok.*;

@Data
@NoArgsConstructor
public class TransactionStats {
    private long count;
    private double totalAmount;
    private double averageAmount;
    private double maxAmount;

    public TransactionStats update(Transaction tx) {
        count++;
        totalAmount += tx.getAmount();
        averageAmount = totalAmount / count;

        if (tx.getAmount() > maxAmount) {
            maxAmount = tx.getAmount();
        }
        return this;
    }

}

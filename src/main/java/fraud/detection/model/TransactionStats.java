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
        TransactionStats updated = new TransactionStats();
        updated.count = this.count + 1;
        updated.totalAmount = this.totalAmount + tx.getAmount();
        updated.averageAmount = updated.totalAmount / updated.count;
        updated.maxAmount = Math.max(this.maxAmount, tx.getAmount());
        return updated;
    }

}

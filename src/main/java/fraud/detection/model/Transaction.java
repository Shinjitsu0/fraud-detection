package fraud.detection.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "transaction")
@Data
@NoArgsConstructor
public class Transaction {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @JsonProperty("id")
    private UUID id;

    @JsonProperty("amount")
    @Column(nullable = false)
    private Double amount;

    @JsonProperty("currency")
    @Column(nullable = false, length = 3)
    private String currency;

    @JsonProperty("user_id")
    @Column(name = "user_id", nullable = false)
    private Long userId;

    @JsonProperty("status")
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;

    @JsonProperty("timestamp")
    @Column(nullable = false)
    private Instant timestamp;

    public Transaction(Double amount, String currency, Long userId) {
        this.amount = amount;
        this.currency = currency;
        this.userId = userId;
        this.status = Status.NEW;
        this.timestamp = Instant.now();
    }

    public enum Status {
        @JsonProperty("NEW") NEW,
        @JsonProperty("SUSPICIOUS") SUSPICIOUS,
        @JsonProperty("CONFIRMED") CONFIRMED
    }
}

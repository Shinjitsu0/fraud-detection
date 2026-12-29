package fraud.detection.config;

import jakarta.validation.constraints.Positive;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Пороги правил выявления мошенничества.
 *
 * <p>Связываются из префикса {@code fraud.rules.*} (application.properties)
 * и проверяются при старте: невалидные значения не дадут подняться контексту.</p>
 */
@Data
@Validated
@ConfigurationProperties(prefix = "fraud.rules")
public class FraudRulesProperties {

    /** Любая транзакция больше этой суммы — мошенничество (MAX_AMOUNT). */
    @Positive
    private double maxAmount = 5000.0;

    /** Минимальное число транзакций в сессии для правила HIGH_AVG. */
    @Positive
    private int minCountHighAvg = 3;

    /** Средняя сумма выше этого значения при min-count-high-avg транзакциях (HIGH_AVG). */
    @Positive
    private double averageAmountHighAvg = 2000.0;

    /** Минимальное число транзакций в сессии для правила INTENSIVE. */
    @Positive
    private int minCountIntensive = 5;

    /** Окно в минутах, за которое должно набраться min-count-intensive транзакций (INTENSIVE). */
    @Positive
    private long windowMinutesIntensive = 2;
}

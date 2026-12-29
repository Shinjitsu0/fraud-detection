package fraud.detection.service;

import fraud.detection.repository.TransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Service
public class FraudProcessor {
    private final TransactionRepository repository;
    private static final Logger log = LoggerFactory.getLogger(FraudProcessor.class);

    @Autowired
    public FraudProcessor(TransactionRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = "fraud-alerts", groupId = "fraud-processor")

    @Transactional
    public void handleFraudAlert(String message) {
        if (message != null && message.startsWith("Fraud detected|")) {
            log.info("Получен алерт: {}", message);
            try {
                String[] parts = message.split("\\|");
                Map<String, String> data = new HashMap<>();

                for (int i = 1; i < parts.length; i++) {
                    String[] keyValue = parts[i].split("=", 2);
                    if (keyValue.length == 2) {
                        data.put(keyValue[0], keyValue[1]);
                    }
                }

                String userIdStr = data.get("userId");
                if (userIdStr != null) {
                    Long userId = Long.parseLong(userIdStr);

                    Instant start = parseInstant(data.get("start"));
                    Instant end = parseInstant(data.get("end"));

                    if (start != null && end != null) {
                        repository.markSuspiciousInWindow(userId, start, end);
                    } else {
                        repository.markSuspicious(userId);
                    }
                }

            } catch (Exception e) {
                log.error("Failed to parse fraud message: {}", message);
                e.printStackTrace();
            }
        }
    }

    private Instant parseInstant(String epochMillis) {
        if (epochMillis == null || epochMillis.isEmpty()) {
            return null;
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(epochMillis));
        } catch (NumberFormatException e) {
            log.warn("Invalid timestamp in alert: {}", epochMillis);
            return null;
        }
    }
}

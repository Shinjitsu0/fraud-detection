package fraud.detection.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import fraud.detection.model.Transaction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Извлекает event-time из поля {@code timestamp} сообщения Debezium (формат unwrap, ISO-8601).
 *
 * <p>Без этого экстрактора Kafka Streams строит session windows по времени записи
 * сообщения в Kafka (CreateTime = время WAL-коммита), а не по времени операции,
 * из-за чего окно не совпадает с полем {@code timestamp} в БД и транзакции
 * никогда не помечаются как SUSPICIOUS.</p>
 */
public class TransactionTimestampExtractor implements TimestampExtractor {

    private static final Logger log = LoggerFactory.getLogger(TransactionTimestampExtractor.class);

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Object value = record.value();
        try {
            // Kafka Streams может передать как сырые байты, так и уже
            // десериализованный объект — поддерживаем оба варианта.
            if (value instanceof byte[] bytes && bytes.length > 0) {
                JsonNode node = objectMapper.readTree(bytes);
                String timestamp = node.path("timestamp").asText(null);
                if (timestamp != null && !timestamp.isEmpty()) {
                    return Instant.parse(timestamp).toEpochMilli();
                }
            } else if (value instanceof Transaction tx && tx.getTimestamp() != null) {
                return tx.getTimestamp().toEpochMilli();
            }
            log.debug("TransactionTimestampExtractor: не удалось извлечь event-time из value ({}), "
                    + "fallback на record.timestamp()={}", value == null ? "null" : value.getClass().getSimpleName(), record.timestamp());
            return record.timestamp();
        } catch (Exception e) {
            log.warn("TransactionTimestampExtractor: ошибка парсинга, fallback на record.timestamp()={}", record.timestamp(), e);
            return record.timestamp();
        }
    }
}

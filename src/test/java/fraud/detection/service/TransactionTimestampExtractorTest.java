package fraud.detection.service;

import fraud.detection.model.Transaction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionTimestampExtractorTest {

    private final TransactionTimestampExtractor extractor = new TransactionTimestampExtractor();

    @Test
    void shouldExtractEventTimeFromDebeziumPayload() {
        long expected = Instant.parse("2026-11-27T07:19:12.183Z").toEpochMilli();
        byte[] value = ("{\"id\":\"1\",\"amount\":100.0,\"currency\":\"USD\","
                + "\"user_id\":1,\"status\":\"NEW\",\"timestamp\":\"2026-11-27T07:19:12.183Z\"}")
                .getBytes(StandardCharsets.UTF_8);

        ConsumerRecord<Object, Object> record =
                new ConsumerRecord<>("topic", 0, 0L, "key", value);
        record.headers().add("dummy", new byte[]{1});

        assertThat(extractor.extract(record, 0L)).isEqualTo(expected);
    }

    @Test
    void shouldExtractEventTimeFromDeserializedTransaction() {
        long expected = Instant.parse("2026-11-27T07:19:12.183Z").toEpochMilli();
        Transaction tx = new Transaction(100.0, "USD", 1L);
        tx.setTimestamp(Instant.ofEpochMilli(expected));

        ConsumerRecord<Object, Object> record =
                new ConsumerRecord<>("topic", 0, 0L, "key", tx);

        assertThat(extractor.extract(record, 0L)).isEqualTo(expected);
    }

    @Test
    void shouldFallBackToRecordTimestampOnMalformedPayload() {
        ConsumerRecord<Object, Object> record =
                new ConsumerRecord<>("topic", 0, 0L, 1_000_000L, TimestampType.CREATE_TIME,
                        null, -1, -1, "key", "not-json".getBytes(StandardCharsets.UTF_8), new RecordHeaders());

        assertThat(extractor.extract(record, 0L)).isEqualTo(1_000_000L);
    }
}

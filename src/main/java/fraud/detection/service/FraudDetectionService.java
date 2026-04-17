package fraud.detection.service;

import fraud.detection.model.Transaction;
import fraud.detection.model.TransactionStats;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.kstream.internals.SessionWindow;
import org.apache.kafka.streams.state.SessionStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

@EnableKafkaStreams
@Service
public class FraudDetectionService {
    private static final Logger log = LoggerFactory.getLogger(FraudDetectionService.class);

    @Value("${kafka.topics.transaction:transactions.public.transaction}")
    private String transactionTopic;

    @Value("${kafka.topics.fraud-alerts:fraud-alerts}")
    private String fraudAlertsTopic;

    @Value("${spring.kafka.ssl.trust-store-location:ssl/kafka.client.truststore.jks}")
    private String truststoreLocation;

    @Value("${spring.kafka.ssl.key-store-location:ssl/kafka.client.keystore.jks}")
    private String keystoreLocation;

    private static final Duration INACTIVITY_GAP = Duration.ofMinutes(5);
    private static final Duration GRACE_PERIOD = Duration.ofMinutes(1);

    @Bean
    public KStream<Windowed<String>, String> kStream(StreamsBuilder builder) {
        JsonSerde<Transaction> transactionSerde = new JsonSerde<>(Transaction.class);
        JsonSerde<TransactionStats> statsSerde = new JsonSerde<>(TransactionStats.class);
        Serde<String> stringSerde = Serdes.String();

        KStream<String, Transaction> stream = builder.stream(
                transactionTopic,
                Consumed.with(stringSerde, transactionSerde)
        );

        stream.peek((key, transaction) -> {
            log.info("Транзакция: {}", transaction);
            log.info("UserId: {}", transaction != null ? transaction.getUserId() : "null");
        });

        Initializer<TransactionStats> statsInitializer = TransactionStats::new;

        Aggregator<String, Transaction, TransactionStats> statsAggregator =
                (userId, transaction, stats) -> {
                    if (stats == null) {
                        stats = new TransactionStats();
                    }
                    if (transaction == null) {
                        return stats;
                    }
                    return stats.update(transaction);
                };

        Merger<String, TransactionStats> statsMerger =
                (userId, stats1, stats2) -> {
                    if (stats1 == null && stats2 == null) {
                        return new TransactionStats();
                    }
                    if (stats1 == null) {
                        return stats2;
                    }
                    if (stats2 == null) {
                        return stats1;
                    }

                    TransactionStats merged = new TransactionStats();
                    merged.setCount(stats1.getCount() + stats2.getCount());
                    merged.setTotalAmount(stats1.getTotalAmount() + stats2.getTotalAmount());
                    merged.setAverageAmount(merged.getTotalAmount() / merged.getCount());
                    merged.setMaxAmount(Math.max(stats1.getMaxAmount(), stats2.getMaxAmount()));
                    return merged;
                };

        KTable<Windowed<String>, TransactionStats> statsTable = stream
                .filter((key, tx) -> tx != null && tx.getStatus() == Transaction.Status.NEW)
                .selectKey((key, tx) -> {
                    if (tx == null || tx.getUserId() == null) {
                        return "unknown";
                    }
                    return tx.getUserId().toString();
                })
                .groupByKey(Grouped.with(stringSerde, transactionSerde))
                .windowedBy(SessionWindows.ofInactivityGapAndGrace(INACTIVITY_GAP, GRACE_PERIOD))
                .aggregate(
                        statsInitializer,
                        statsAggregator,
                        statsMerger,
                        Materialized.<String, TransactionStats, SessionStore<Bytes, byte[]>>as("transaction-session-stats-store")
                                .withKeySerde(stringSerde)
                                .withValueSerde(statsSerde)
                );

        statsTable.toStream()
                .filter((windowedKey, stats) -> {
                    if (windowedKey == null || stats == null) {
                        return false;
                    }

                    try {
                        SessionWindow session = (SessionWindow) windowedKey.window();
                        long sessionDurationMinutes = (session.end() - session.start()) / 60000;

                        boolean maxAmountExceeded = false;
                        boolean multipleHighAvgTx = false;
                        boolean shortIntensiveSession = false;

                        if (stats.getMaxAmount() > 5000) {
                            maxAmountExceeded = true;
                        }

                        if (stats.getCount() >= 3 && stats.getAverageAmount() > 2000) {
                            multipleHighAvgTx = true;
                        }

                        if (stats.getCount() >= 5 && sessionDurationMinutes <= 2) {
                            shortIntensiveSession = true;
                        }

                        return maxAmountExceeded || multipleHighAvgTx || shortIntensiveSession;
                    } catch (Exception e) {
                        log.error("Ошибка при фильтрации: {}", e.getMessage());
                        return false;
                    }
                })
                .map((windowedKey, stats) -> {
                    if (windowedKey == null || stats == null) {
                        return KeyValue.pair("unknown", "Fraud detected|ERROR|null data");
                    }

                    try {
                        SessionWindow session = (SessionWindow) windowedKey.window();

                        //причина
                        String reason = "UNKNOWN";
                        if (stats.getMaxAmount() > 5000) {
                            reason = "MAX_AMOUNT";
                        } else if (stats.getCount() >= 3 && stats.getAverageAmount() > 2000) {
                            reason = "HIGH_AVG";
                        } else if (stats.getCount() >= 5 && (session.end() - session.start()) / 60000 <= 2) {
                            reason = "INTENSIVE";
                        }

                        String alertMessage = String.format(
                                "Fraud detected|userId=%s|count=%d|total=%.2f|avg=%.2f|max=%.2f|start=%d|end=%d|reason=%s",
                                windowedKey.key() != null ? windowedKey.key() : "unknown",
                                stats.getCount(),
                                stats.getTotalAmount(),
                                stats.getAverageAmount(),
                                stats.getMaxAmount(),
                                session.start(),
                                session.end(),
                                reason
                        );

                        return KeyValue.pair(windowedKey.key() != null ? windowedKey.key() : "unknown", alertMessage);
                    } catch (Exception e) {
                        log.error("Ошибка при формировании алерта: {}", e.getMessage());
                        return KeyValue.pair("unknown", "FRAUD|ERROR|processing error");
                    }
                })
                .to(fraudAlertsTopic, Produced.with(stringSerde, stringSerde));

        return statsTable.toStream()
                .mapValues((windowedKey, stats) -> {
                    if (windowedKey == null || stats == null) {
                        return "User: unknown, No data available";
                    }

                    try {
                        SessionWindow session = (SessionWindow) windowedKey.window();
                        long durationMinutes = (session.end() - session.start()) / 60000;

                        return String.format(
                                "User: %s, Session: %d min, Count: %d, Max: %.2f, Avg: %.2f, Total: %.2f",
                                windowedKey.key(),
                                durationMinutes,
                                stats.getCount(),
                                stats.getMaxAmount(),
                                stats.getAverageAmount(),
                                stats.getTotalAmount()
                        );
                    } catch (Exception e) {
                        return String.format("User: %s, Error processing stats", windowedKey.key());
                    }
                });
    }

    @Bean
    public StreamsBuilderFactoryBeanConfigurer configurer() {
        return factoryBean -> {
            Objects.requireNonNull(factoryBean.getStreamsConfiguration()).putAll(sslProperties());
        };
    }

    private Map<String, Object> sslProperties() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SSL");
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststoreLocation);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "changeit");
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystoreLocation);
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "changeit");
        return props;
    }
}
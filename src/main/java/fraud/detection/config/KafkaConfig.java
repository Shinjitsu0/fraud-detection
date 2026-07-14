package fraud.detection.config;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

@Configuration
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Autowired
    private KafkaAdmin kafkaAdmin;

    //зависимость через конструктор для создания ssl конфига раньше кафка конфига
    private final SslConfig sslConfig;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    @Value("${kafka.topics.transaction:transactions.public.transaction}")
    private String transactionTopic;
    @Value("${kafka.topics.fraud-alerts:fraud-alerts}")
    private String fraudAlertsTopic;

    private static final int TOPIC_PARTITIONS = 5;
    private static final short TOPIC_REPLICATION_FACTOR = 1;

    public KafkaConfig(SslConfig sslConfig) {
        this.sslConfig = sslConfig;
    }

    @PostConstruct
    public void createTopics() {
        createTopicIfNotExists(transactionTopic);
        createTopicIfNotExists(fraudAlertsTopic);
    }

    @Bean
    public ProducerFactory<String, String> stringProducerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, String> stringKafkaTemplate() {
        return new KafkaTemplate<>(stringProducerFactory());
    }

    private void createTopicIfNotExists(String topicName) {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            boolean topicExists = admin.listTopics().names().get()
                    .stream().anyMatch(t -> t.equals(topicName));

            if (!topicExists) {
                log.info("Создаём топик: {}", topicName);
                NewTopic newTopic = new NewTopic(topicName, TOPIC_PARTITIONS, TOPIC_REPLICATION_FACTOR);
                admin.createTopics(Collections.singleton(newTopic)).all().get();
                log.info("Топик создан: {}", topicName);
            } else {
                log.info("Топик существует: {}", topicName);
            }
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                log.info("Топик уже существует: {}", topicName);
            } else {
                log.error("Ошибка при создании топика {}: {}", topicName, e.getMessage(), e);
            }
        } catch (Exception e) {
            log.error("Ошибка при проверке/создании топика {}: {}", topicName, e.getMessage(), e);
        }
    }
}
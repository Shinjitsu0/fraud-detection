package fraud.detection.config;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import java.io.File;

@Configuration
@EnableKafka
public class SslConfig {

    private static final Logger log = LoggerFactory.getLogger(SslConfig.class);

    @Value("${spring.kafka.ssl.trust-store-location:ssl/kafka.client.truststore.jks}")
    private String truststoreLocation;

    @Value("${spring.kafka.ssl.key-store-location:ssl/kafka.client.keystore.jks}")
    private String keystoreLocation;

    @PostConstruct
    public void init() {
        log.info("Валидация конфигурации SLL");

        checkFileExists("Truststore", truststoreLocation);
        checkFileExists("Keystore", keystoreLocation);

        log.info("Валидация пройдена");
    }

    private void checkFileExists(String name, String path) {
        if (path == null || path.isEmpty()) {
            throw new IllegalStateException(name + " локация ключей сконфигурирована неправильно");
        }
        File file = new File(path);
        if (!file.exists()) {
            throw new IllegalStateException(name + " файл не найден: " + path);
        }
        if (!file.canRead()) {
            throw new IllegalStateException(name + " не удается прочитать файл: " + path);
        }
    }
}

# Fraud Detection Service

## О проекте

Сервис для обнаружения мошеннических транзакций в реальном времени на основе **Apache Kafka Streams**. Система анализирует поток транзакций из базы данных PostgreSQL через **Debezium CDC** (Change Data Capture), выявляет подозрительные паттерны с помощью **Session Windows** и отправляет алерты в отдельный Kafka топик.

## Технологический стек

| Компонент | Технология | Назначение |
|-----------|------------|------------|
| **Язык** | Java 17 | Основной язык разработки |
| **Фреймворк** | Spring Boot 3.2.5 | Контейнер IoC, REST API, конфигурация |
| **Stream Processing** | Apache Kafka Streams | Обработка потока транзакций в реальном времени |
| **Message Broker** | Apache Kafka | Очередь сообщений, транспортная шина |
| **CDC** | Debezium Connect | Capture Data Change из PostgreSQL |
| **Database** | PostgreSQL 15 | Хранение транзакций |
| **ORM** | Spring Data JPA / Hibernate | Работа с базой данных |
| **Serialization** | Jackson JSON | Сериализация/десериализация сообщений |
| **Containerization** | Docker / Docker Compose | Контейнеризация всех сервисов |
| **SSL/TLS** | OpenSSL / Keytool | Шифрование коммуникаций между сервисами |
| **Build Tool** | Maven | Сборка проекта и управление зависимостями |

## Как это работает

### 1. Capture Data Change (CDC)

- **Debezium Connect** подключается к PostgreSQL и читает WAL (Write-Ahead Log)
- При вставке новой транзакции через `POST /transactions` Debezium отправляет событие в Kafka топик `transactions.public.transaction`
- Сообщение содержит полную информацию о транзакции в формате JSON

### 2. Stream Processing (Kafka Streams)

- **Fraud Detection Service** читает топик с транзакциями
- Группирует транзакции по `userId` с помощью **Session Windows** (период неактивности 5 минут)
- Для каждой сессии агрегирует статистику:
   - Количество транзакций
   - Общая сумма
   - Средняя сумма
   - Максимальная сумма
- Агрегаты хранятся в **RocksDB** (state store) для отказоустойчивости

### 3. Fraud Detection Logic

| Правило | Условие | Пример |
|---------|---------|--------|
| **MAX_AMOUNT** | Любая транзакция > 5000 | `{amount: 6000}` |
| **HIGH_AVG** | 3+ транзакций, средняя сумма > 2000 | `[2500, 3000, 3500]` avg=3000 |
| **INTENSIVE** | 5+ транзакций за 2 минуты | 5 транзакций за 90 секунд |

### Настройка порогов

Пороги задаются в `application.properties` (префикс `fraud.rules.*`) и проверяются при старте — с невалидными значениями приложение не поднимется:

| Свойство | По умолчанию | Правило |
|----------|--------------|---------|
| `fraud.rules.max-amount` | 5000 | MAX_AMOUNT |
| `fraud.rules.min-count-high-avg` | 3 | HIGH_AVG |
| `fraud.rules.average-amount-high-avg` | 2000 | HIGH_AVG |
| `fraud.rules.min-count-intensive` | 5 | INTENSIVE |
| `fraud.rules.window-minutes-intensive` | 2 | INTENSIVE |

### 4. Alerting

- При срабатывании любого правила формируется алерт
- Алерт отправляется в топик `fraud-alerts`
- Формат алерта: `Fraud detected|userId=123|count=5|total=15000.00|avg=3000.00|max=6000.00|reason=MAX_AMOUNT`

## API Endpoints

### Создать транзакцию

```http
POST /transactions
Content-Type: application/json

{
    "amount": 2500.00,
    "currency": "RUB",
    "user_id": 12345
}
```

### Получить список транзакций

Свежие сверху. Параметры необязательны: `status` (NEW, SUSPICIOUS, CONFIRMED), `user_id`, `limit` (от 1 до 1000, по умолчанию 50).

```http
GET /transactions
GET /transactions?status=SUSPICIOUS
GET /transactions?user_id=12345&limit=10
```

### Получить транзакцию по id

```http
GET /transactions/{id}
```

Если id не найден — ответ 404.

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/transactions?user_id=12345"
Invoke-RestMethod -Uri "http://localhost:8080/transactions?status=SUSPICIOUS"
```

## 🔐 Инструкция по созданию SSL сертификатов

### 1. Создаем конфигурационный файл для сертификатов

### Создайте файл `openssl-san.cnf` в папке `.\ssl`:

```ini
[req]
default_bits = 4096
prompt = no
default_md = sha256
distinguished_name = dn
req_extensions = v3_req

[dn]
C = RU
ST = Moscow
L = Moscow
O = Fraud Detection
CN = Kafka CA

[v3_req]
subjectAltName = @alt_names
basicConstraints = CA:TRUE
keyUsage = keyCertSign, cRLSign
```
### 2. Создайте файл server-san.cnf

```ini
[req]
default_bits = 4096
prompt = no
default_md = sha256
distinguished_name = dn
req_extensions = v3_req

[dn]
C = RU
ST = Moscow
L = Moscow
O = Fraud Detection
CN = kafka

[v3_req]
subjectAltName = @alt_names
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth

[alt_names]
DNS.1 = localhost
DNS.2 = kafka
DNS.3 = connect
DNS.4 = zookeeper
DNS.5 = broker
DNS.6 = *.kafka
IP.1 = 127.0.0.1
IP.2 = 0.0.0.0
```
### 3. Создайте файл client-san.cnf
```ini
[dn]
C = RU
ST = Moscow
L = Moscow
O = Fraud Detection
CN = kafka-client

[v3_req]
subjectAltName = @alt_names
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth

[alt_names]
DNS.1 = localhost
DNS.2 = kafka
DNS.3 = connect
```
### 4. Создаем корневой сертификат (CA)

```bash
# Генерируем приватный ключ CA
openssl genrsa -out ca-key.pem 4096

# Создаем самоподписанный сертификат CA с SAN
openssl req -x509 -new -nodes -key ca-key.pem -sha256 -days 3650 \
  -out ca-cert.pem \
  -config openssl-san.cnf \
  -extensions v3_req

# Проверяем сертификат CA
openssl x509 -in ca-cert.pem -text -noout
```
### 5. Создаем сертификат для сервера

```bash
# Генерируем приватный ключ для Kafka
openssl genrsa -out kafka-server-key.pem 4096

# Создаем CSR (Certificate Signing Request) для Kafka
openssl req -new -key kafka-server-key.pem -out kafka-server.csr \
-config server-san.cnf

# Подписываем сертификат Kafka корневым CA
openssl x509 -req -in kafka-server.csr -CA ca-cert.pem -CAkey ca-key.pem \
-CAcreateserial -out kafka-server-cert.pem -days 3650 -sha256 \
-extfile server-san.cnf -extensions v3_req

# Проверяем SAN в сертификате
openssl x509 -in kafka-server-cert.pem -text -noout | findstr "DNS"
```

### 6. Создаем клиентский сертификат

```bash
# Генерируем приватный ключ для клиента
openssl genrsa -out kafka-client-key.pem 4096

# Создаем CSR для клиента
openssl req -new -key kafka-client-key.pem -out kafka-client.csr \
  -config client-san.cnf

# Подписываем клиентский сертификат
openssl x509 -req -in kafka-client.csr -CA ca-cert.pem -CAkey ca-key.pem \
  -CAcreateserial -out kafka-client-cert.pem -days 3650 -sha256 \
  -extfile client-san.cnf -extensions v3_req
```

### 7. Конвертируем в JKS и PKCS12 форматы

```bash
# Создаем PKCS12 для Kafka сервера
openssl pkcs12 -export -in kafka-server-cert.pem -inkey kafka-server-key.pem \
  -out kafka-server.p12 -name kafka-server -password pass:changeit \
  -CAfile ca-cert.pem -caname root

# Конвертируем PKCS12 в JKS (Kafka ожидает JKS)
keytool -importkeystore -srckeystore kafka-server.p12 -srcstoretype pkcs12 \
  -srcstorepass changeit -destkeystore kafka.server.keystore.jks \
  -deststorepass changeit -destkeypass changeit

# Создаем PKCS12 для клиента
openssl pkcs12 -export -in kafka-client-cert.pem -inkey kafka-client-key.pem \
  -out kafka-client.p12 -name kafka-client -password pass:changeit \
  -CAfile ca-cert.pem -caname root

# Конвертируем клиентский PKCS12 в JKS
keytool -importkeystore -srckeystore kafka-client.p12 -srcstoretype pkcs12 \
  -srcstorepass changeit -destkeystore kafka.client.keystore.jks \
  -deststorepass changeit -destkeypass changeit

# Создаем truststore (содержит только CA)
keytool -keystore kafka.server.truststore.jks -alias CARoot -importcert \
  -file ca-cert.pem -storepass changeit -noprompt

keytool -keystore kafka.client.truststore.jks -alias CARoot -importcert \
  -file ca-cert.pem -storepass changeit -noprompt
```

### 8. Создаем файл с паролями
Создайте файл ssl_creds в папке .\ssl с содержимым:

```text
changeit
```
### 9. Проверяем созданные файлы
```bash
# Проверяем содержимое JKS
keytool -list -keystore kafka.server.keystore.jks -storepass changeit
keytool -list -keystore kafka.server.truststore.jks -storepass changeit

# Проверяем сертификаты в JKS
keytool -list -v -keystore kafka.server.keystore.jks -storepass changeit | findstr "DNS"
```


### 10. Финальная структура папки
```bash
Get-ChildItem .\ssl
```
 Должны увидеть
```ini
ca-cert.pem
ca-key.pem
kafka.server.keystore.jks
kafka.server.truststore.jks
kafka.client.keystore.jks
kafka.client.truststore.jks
ssl_creds
```

# 🚀 Быстрый старт

## Требования

- Docker Desktop
- Java 17
- Maven

## Запуск
### 1. Создать сертификаты

### 2. Собрать приложение
```bash
mvn clean package -DskipTests
```

### 3. Запустить все сервисы
```bash
docker-compose up -d
```
### 4. Создать транзакцию
```ini
POST /transactions
Content-Type: application/json

{
    "amount": 12345.0,
    "currency": "RUB",
    "user_id": 123
}
```
Ответ
```ini
{
    "id": "8978ebaf-63bf-4d91-968e-3466ee225d13",
    "amount": 12345.0,
    "currency": "RUB",
    "user_id": 123,
    "status": "NEW",
    "timestamp": "2026-04-17T13:50:30.198073252Z"
}
```

### 5. Проверить логи
```bash
docker-compose logs -f fraud-detection-app
```
```text
Транзакция: Transaction(id=8978ebaf-63bf-4d91-968e-3466ee225d13, amount=12345.0, currency=RUB, userId=123, status=NEW, timestamp=2026-04-17T13:50:30.198073Z)
Fraud detected|userId=123|count=1|total=12345.00|avg=12345.00|max=12345.00|start=1776433830676|end=1776433830676|reason=MAX_AMOUN
```
### 5. Проверить БД
```bash
docker exec -it fraud-detection-postgres-1 psql -U debezium -d transactions_db
```
```ini
SELECT * FROM transaction;

                  id                  | amount | currency | user_id |   status   |           timestamp           
--------------------------------------+--------+----------+---------+------------+-------------------------------
 8978ebaf-63bf-4d91-968e-3466ee225d13 |  12345 | RUB      |     123 | SUSPICIOUS | 
(1 rows)

```

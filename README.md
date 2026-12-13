# Digital Banking & Fraud Detection Platform

A microservices-based banking backend that demonstrates how modern financial workflows combine synchronous APIs, asynchronous events, Redis, and compensating transactions to provide reliable account operations.

This project is inspired by the digital banking microservices implementation in [this YouTube build](https://www.youtube.com/watch?v=7Upc4iCsSh4&t=22109s). It is an educational system, not a production banking implementation.

## Why This Project Stands Out

- **Event-driven architecture:** Apache Kafka decouples transaction, fraud, account, and notification workflows.
- **Distributed transaction pattern:** A Saga-style transfer flow debits the sender, evaluates the transfer, and credits or refunds the appropriate account.
- **Real-time fraud controls:** Redis-backed velocity, amount-anomaly, and balance-percentage checks evaluate each transfer.
- **Security verification:** Suspicious transfers enter a five-minute OTP challenge before they can complete.
- **API gateway protection:** Spring Cloud Gateway routes public traffic and applies Redis-backed rate limiting.
- **External payment integration:** Razorpay order creation and webhook handling cover the payment lifecycle.
- **Independent data ownership:** Account, transaction, and payment domains use separate PostgreSQL databases.

## Architecture

```mermaid
flowchart LR
    Client --> Gateway[API Gateway :8080]

    Gateway -->|/api/v1/accounts| Account[Account Service :8081]
    Gateway -->|/api/v1/transactions| Transaction[Transaction Service :8082]
    Gateway -->|/api/v1/payments| Payment[Payment Service :8083]

    Account --> PostgreSQL[(PostgreSQL)]
    Transaction --> PostgreSQL
    Payment --> PostgreSQL
    Transaction --> Redis[(Redis)]

    Transaction -->|Feign| Account
    Fraud[Fraud Detection :8084] -->|Feign| Account

    Transaction <-->|Kafka events| Fraud
    Transaction -->|Kafka events| Notification[Notification Service :8085]
    Payment -->|Kafka events| Notification
    Account <-->|Kafka events| Transaction

    Kafka[(Apache Kafka)]
    Transaction -.-> Kafka
    Fraud -.-> Kafka
    Account -.-> Kafka
    Payment -.-> Kafka
    Notification -.-> Kafka
```

## How a Transfer Works

1. The client calls the API Gateway to create a transfer.
2. The Transaction Service synchronously deducts the sender balance through an OpenFeign call.
3. The transaction is persisted as `PROCESSING` and a `transaction.initiated` event is published.
4. The Fraud Detection Service checks Redis for transaction velocity, unusual amounts, and balance risk.
5. A clean transfer publishes `fraud.check.clean`; the receiver is credited and the transaction becomes `COMPLETED`.
6. A suspicious transfer generates a six-digit OTP, stores it in Redis for five minutes, and moves the transaction to `PENDING_VERIFICATION`.
7. Correct OTP verification completes the transfer. An expired or incorrect OTP triggers the compensation flow:
   - the sender is refunded;
   - the transaction is marked `FLAGGED`;
   - the account is blocked for wrong-OTP attempts;
   - refund and fraud events notify downstream services.

This demonstrates the core Saga idea: a distributed workflow keeps a durable record of every state and reverses completed local work when the overall operation fails.

## Domain Services

| Service | Responsibility | Port |
|---|---|---:|
| API Gateway | Request routing and Redis-based rate limiting | 8080 |
| Account Service | Account creation, balance operations, account status | 8081 |
| Transaction Service | Transfer orchestration, Saga compensation, OTP verification | 8082 |
| Payment Service | Razorpay orders and payment webhooks | 8083 |
| Fraud Detection Service | Velocity, amount, and balance-risk evaluation | 8084 |
| Notification Service | Kafka-driven alerts for OTP, transfers, refunds, and payments | 8085 |

## Technology Stack

- Java 21
- Spring Boot 4
- Spring Cloud Gateway
- Spring Cloud OpenFeign
- Spring Data JPA
- Spring for Apache Kafka
- PostgreSQL
- Redis
- Apache Kafka (KRaft mode)
- Razorpay Java SDK
- Maven
- Docker Compose

## Local Setup

### Prerequisites

- JDK 21
- Maven 3.9+
- PostgreSQL
- Redis
- Docker

### 1. Start Kafka

```bash
docker compose up -d
```

Kafka is available on `localhost:9092`. The Compose file also defines an isolated Docker network and Kafka data volume.

### 2. Start PostgreSQL

Create the following databases:

- `account_db`
- `transaction_db`
- `payment_db`

The default credentials configured in the services are:

```text
username: postgres
password: postgres
```

Update each `application.yaml` if your local PostgreSQL setup differs.

### 3. Start Redis

Use the Redis default port:

```text
localhost:6379
```

### 4. Configure Razorpay

Before starting the Payment Service, replace the placeholder values in `payment-service/src/main/resources/application.yaml`:

```yaml
razorpay:
  key-id: rzp_xxx
  key-secret: rzp_xxx
  webhook-secret: rzp_xxx
```

Do not commit real credentials.

### 5. Run the Services

Run each module from a separate terminal:

```bash
cd api-gateway && ./mvnw spring-boot:run
cd account-service && ./mvnw spring-boot:run
cd transaction-service && ./mvnw spring-boot:run
cd fraud-detection-service && ./mvnw spring-boot:run
cd payment-service && ./mvnw spring-boot:run
cd notification-service && ./mvnw spring-boot:run
```

Use the API Gateway at `http://localhost:8080` for account, transaction, and payment requests.

## API Examples

### Create an account

```bash
curl -X POST http://localhost:8080/api/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{
    "accountHolderName": "Alex Morgan",
    "email": "alex@example.com",
    "phone": "9876543210",
    "accountType": "SAVINGS",
    "initialDeposit": 10000
  }'
```

### Get an account or balance

```bash
curl http://localhost:8080/api/v1/accounts/{accountNumber}
curl http://localhost:8080/api/v1/accounts/{accountNumber}/balance
```

### Initiate a transfer

```bash
curl -X POST http://localhost:8080/api/v1/transactions/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "senderAccountNumber": "SENDER_ACCOUNT",
    "receiverAccountNumber": "RECEIVER_ACCOUNT",
    "amount": 250,
    "description": "Invoice settlement"
  }'
```

### Verify a suspicious transfer

```bash
curl -X POST \
  "http://localhost:8080/api/v1/transactions/{transactionId}/verify?otp=123456"
```

### Create a Razorpay order

```bash
curl -X POST http://localhost:8080/api/v1/payments/create-order \
  -H "Content-Type: application/json" \
  -d '{
    "accountNumber": "ACCOUNT_NUMBER",
    "amount": 499,
    "description": "Account top-up"
  }'
```

Razorpay sends payment status updates to:

```text
POST /api/v1/payments/webhook
```

## Fraud Rules

The Fraud Detection Service currently applies configurable rules:

| Rule | Default |
|---|---|
| 60-second velocity limit | More than 5 transactions |
| Amount anomaly | More than 5x the stored running average |
| Balance exposure | More than 90% of the sender balance |

Configuration is in `fraud-detection-service/src/main/resources/application.yaml`.

## Health Checks

Actuator health and info endpoints are enabled for the services:

```text
http://localhost:8080/actuator/health
http://localhost:8081/actuator/health
http://localhost:8082/actuator/health
http://localhost:8083/actuator/health
http://localhost:8084/actuator/health
http://localhost:8085/actuator/health
```

The gateway also exposes gateway route information at `/actuator/gateway`.

## Engineering Improvements Before Production

This repository is intentionally a learning and portfolio implementation. A production-grade version would add:

- Authentication and authorization with JWT/OAuth2
- Idempotency keys and outbox/inbox patterns for Kafka reliability
- Webhook signature verification and replay protection
- Optimistic locking or database-level constraints for balance updates
- Distributed tracing and centralized log aggregation
- Automated unit, integration, and contract tests
- Container images and Kubernetes orchestration
- Real notification delivery through email or SMS
- Secrets management and environment-specific configuration
- Observable metrics, alerts, and machine-learning-based risk scoring

## Test

Run the test suite for each module:

```bash
cd account-service && ./mvnw test
cd transaction-service && ./mvnw test
cd fraud-detection-service && ./mvnw test
cd payment-service && ./mvnw test
cd notification-service && ./mvnw test
cd api-gateway && ./mvnw test
```

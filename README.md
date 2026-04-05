# Kafka POC

This is a Node.js project demonstrating Kafka producer and consumer using Kafkajs. It showcases various Kafka features including topic management, producers (regular and idempotent), consumers, and consumer groups.

## Architecture

The project sets up a complete Kafka ecosystem using Docker Compose:

- **Zookeeper**: Coordination service for Kafka
- **Kafka Broker**: Message broker running on `localhost:9092`
- **Schema Registry**: Schema management for Avro messages on `localhost:8081`
- **KSQLDB**: Stream processing engine
- **Kafka UI**: Web interface for monitoring Kafka clusters

## Topics

The project manages the following topics:

- `orders`: Main topic for order events (3 partitions, delete policy, 7-day retention)
- `users`: User data topic (3 partitions, compact policy for KTable semantics)
- `orders.dlq`: Dead Letter Queue for failed message processing (1 partition)
- `orders.enriched`: Output topic for stream processing results (3 partitions)

## Prerequisites

- Node.js (v14 or higher)
- Docker and Docker Compose

## Setup

1. Start the Kafka infrastructure:
   ```bash
   docker-compose up -d
   ```

2. Install dependencies:
   ```bash
   npm install
   ```

## Usage

### 1. Create Topics

First, create the required topics using the admin client:

```bash
node src/admin.js
```

This will create all topics with appropriate configurations.

### 2. Run Producers

#### Regular Producer
Send messages to the `orders` topic:

```bash
npm run producer
```

#### Idempotent Producer (Exactly-Once Semantics)
Send transactional messages across multiple topics:

```bash
node src/producers/idempotent-producer.js
```

### 3. Run Consumers

#### Single Consumer
Subscribe to the `orders` topic:

```bash
npm run consumer
```

#### Consumer Group
Run multiple consumer instances for load balancing:

```bash
# Terminal 1
GROUP_MEMBER=1 node src/consumers/consumer-group.js

# Terminal 2
GROUP_MEMBER=2 node src/consumers/consumer-group.js
```

## Key Features Demonstrated

- **Topic Management**: Creating topics with custom configurations
- **Message Partitioning**: Using message keys for consistent partitioning
- **Consumer Groups**: Load balancing and rebalancing across multiple consumers
- **Idempotent Producers**: Exactly-once delivery semantics
- **Transactional Producers**: Atomic writes across multiple topics
- **Dead Letter Queues**: Handling failed message processing
- **Schema Registry Integration**: Ready for Avro schema management

## Configuration

The Kafka client is configured in `src/client.js` and can be customized via environment variables:

- `KAFKA_BROKER`: Kafka broker URL (default: `localhost:9092`)

## Monitoring

- **Kafka UI**: Access at `http://localhost:8080` for topic monitoring and message browsing
- **KSQLDB CLI**: Interactive stream processing queries

## Development

The project uses:
- **kafkajs**: Official Kafka client for Node.js
- **@kafkajs/confluent-schema-registry**: Schema registry integration
- **avsc**: Avro schema handling
- **dotenv**: Environment variable management
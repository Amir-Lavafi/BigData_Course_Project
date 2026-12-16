# BigData_Course_Project

## 1. Project Overview

This project implements a data streaming pipeline that reads historical Ethereum transactions from a Parquet dataset, transforms them into JSON messages, and publishes them to an Apache Kafka topic.

The pipeline simulates the streaming of historical blockchain transactions at a configurable publishing rate.

**Main technologies:**
- Python 3.10+
- Apache Kafka 4.1.1
- Docker and Docker Compose
- Pandas
- PyArrow
- confluent-kafka

## 2. Project Structure

```text
BigData_Course_Project/
│
├── data/
│   └── transactions.parquet
│
├── producer/
│   ├── main.py
│   └── requirements.txt
│
├── outputs/
│   └── experiment_results.csv
│
├── reports/
│
├── docker-compose.yml
├── README.md
└── .gitignore
```

## 3. Environment Setup

### Requirements

- Python 3.10 or newer
- Docker Desktop
- Docker Compose

### Install Python dependencies

```bash
pip install -r producer/requirements.txt
```

### Start Kafka

From the project root, run:

```bash
docker compose up -d
```

Check that the Kafka container is running:

```bash
docker ps
```

## 4. Kafka Configuration

The Kafka topic used by the project is:

```text
raw-tx-stream
```

Topic configuration:

- Number of partitions: 1
- Replication factor: 1
- Kafka broker address: `localhost:9092`

## 5. Running the Producer

The producer accepts the following command-line arguments:

| Argument | Description | Default |
|---|---|---|
| `--input` | Parquet dataset path | Required |
| `--broker` | Kafka broker address | `localhost:9092` |
| `--topic` | Kafka topic name | `raw-tx-stream` |
| `--limit` | Number of transactions to publish | 5 |
| `--rate` | Target publishing rate (messages/sec) | 100 |

### Example

Publish 100 transactions at 100 messages per second:

```bash
python producer/main.py --input data/transactions.parquet --limit 100 --rate 100
```

## 6. Performance Experiments

Two main experiments were performed using 10,000 transactions each.

| Test | Records | Target Rate | Actual Throughput |
|---|---:|---:|---:|
| A | 10,000 | 100 msg/sec | 100.01 msg/sec |
| B | 10,000 | 500 msg/sec | 499.92 msg/sec |

Both experiments completed without processing or delivery errors.

Detailed results are available in:

```text
outputs/experiment_results.csv
```

## 7. Verifying Kafka Messages

To consume messages from the beginning of the topic:

```bash
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic raw-tx-stream --from-beginning --max-messages 5
```

To inspect the end offset:

```bash
docker exec bigdata-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic raw-tx-stream --time -1
```

The final observed offset was:

```text
raw-tx-stream:0:20105
```

This corresponds to 20,105 accumulated messages (2 * 10000 for "Test A and B", 100 for pretest and 5 for checking that the producer sends data correctly), assuming no message deletion or compaction.

## 8. Message Format

Each Kafka message is a JSON object containing:

- `hash`
- `block_number`
- `block_timestamp`
- `from_address`
- `to_address`
- `value`
- `gas`
- `gas_price`
- `ingestion_time`

The historical transaction timestamp and ingestion timestamp are kept separate.

## 9. Data Handling and Limitations

Missing or empty destination addresses are normalized to JSON `null`.

The original Parquet schema stores `value` as a floating-point (`double`) field. Converting it to an integer does not recover precision that may already have been lost during the original data representation. This is a limitation of the source dataset.

Transactions are sorted by their historical block timestamp before publishing.

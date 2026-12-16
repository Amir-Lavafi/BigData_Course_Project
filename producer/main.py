
import pandas as pd
import json
import argparse
import time

from datetime import datetime, timezone
from confluent_kafka import Producer


def read_dataset(file_path):
    print(f"Reading dataset: {file_path}")
    df = pd.read_parquet(file_path)
    print(f"Loaded {len(df)} transactions.")
    return df


def normalize_address(address):
    if pd.isna(address):
        return None

    address = str(address).strip()

    if address.lower() in ("", "null", "none", "nan"):
        return None

    return address


def convert_integer(value, field_name):
    if pd.isna(value):
        raise ValueError(f"Missing field: {field_name}")

    if isinstance(value, float) and not value.is_integer():
        raise ValueError(f"{field_name} is not an integer: {value}")

    return int(value)


def transform_transaction(row):
    return {
        "hash": str(row["hash"]),
        "block_number": convert_integer(
            row["block_number"], "block_number"
        ),
        "block_timestamp": pd.Timestamp(
            row["block_timestamp"]
        ).isoformat(),
        "from_address": str(row["from_address"]),
        "to_address": normalize_address(row["to_address"]),
        "value": convert_integer(row["value"], "value"),
        "gas": convert_integer(row["gas"], "gas"),
        "gas_price": convert_integer(row["gas_price"], "gas_price"),
        "ingestion_time": datetime.now(timezone.utc).isoformat()
    }


class DeliveryStats:
    def __init__(self):
        self.delivered = 0
        self.failed = 0

    def callback(self, err, message):
        if err is not None:
            self.failed += 1
            print(f"Delivery failed: {err}")
        else:
            self.delivered += 1


def create_producer(broker):
    config = {
        "bootstrap.servers": broker,
        "client.id": "ethereum-data-replayer"
    }
    return Producer(config)


def publish_transactions(
    producer, df, topic, limit, rate, stats
):
    df = df.sort_values("block_timestamp", kind="stable")

    if limit is not None:
        df = df.head(limit)

    total = len(df)

    print(f"\nPublishing {total} transactions...")
    print(f"Target rate: {rate} messages/second")

    interval = 1.0 / rate
    start_time = time.perf_counter()
    next_publish_time = start_time

    processed = 0
    processing_errors = 0

    for _, row in df.iterrows():
        try:
            transaction = transform_transaction(row)
            json_message = json.dumps(transaction)

            # Wait until the next scheduled publishing time
            now = time.perf_counter()
            if now < next_publish_time:
                time.sleep(next_publish_time - now)

            producer.produce(
                topic=topic,
                key=transaction["hash"],
                value=json_message,
                callback=stats.callback
            )

            processed += 1
            producer.poll(0)

            next_publish_time += interval

        except BufferError:
            producer.poll(1)
            processing_errors += 1

        except Exception as e:
            print(f"Error processing transaction: {e}")
            processing_errors += 1

    remaining = producer.flush(timeout=120)
    end_time = time.perf_counter()

    duration = end_time - start_time
    actual_rate = stats.delivered / duration if duration > 0 else 0

    print("\n========== PUBLISHING RESULTS ==========")
    print(f"Records selected: {total}")
    print(f"Records queued: {processed}")
    print(f"Processing errors: {processing_errors}")
    print(f"Successfully delivered: {stats.delivered}")
    print(f"Delivery failures: {stats.failed}")
    print(f"Undelivered messages remaining: {remaining}")
    print(f"Total duration: {duration:.2f} seconds")
    print(f"Actual throughput: {actual_rate:.2f} messages/second")


def main():
    parser = argparse.ArgumentParser(
        description="Ethereum Kafka Data Replayer"
    )

    parser.add_argument("--input", required=True)
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--topic", default="raw-tx-stream")
    parser.add_argument("--limit", type=int, default=5)
    parser.add_argument("--rate", type=float, default=100)

    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate must be greater than zero")

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero")

    df = read_dataset(args.input)
    producer = create_producer(args.broker)
    stats = DeliveryStats()

    publish_transactions(
        producer,
        df,
        args.topic,
        args.limit,
        args.rate,
        stats
    )


if __name__ == "__main__":
    main()

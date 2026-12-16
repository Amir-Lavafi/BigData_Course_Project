
import pandas as pd
import json
import argparse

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

    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(
                f"{field_name} is not an integer: {value}"
            )

    return int(value)


def transform_transaction(row):

    transaction = {

        "hash": str(row["hash"]),

        "block_number": convert_integer(
            row["block_number"], "block_number"
        ),

        "block_timestamp": pd.Timestamp(
            row["block_timestamp"]
        ).isoformat(),

        "from_address": str(row["from_address"]),

        "to_address": normalize_address(
            row["to_address"]
        ),

        "value": convert_integer(
            row["value"], "value"
        ),

        "gas": convert_integer(
            row["gas"], "gas"
        ),

        "gas_price": convert_integer(
            row["gas_price"], "gas_price"
        ),

        "ingestion_time": datetime.now(
            timezone.utc
        ).isoformat()

    }

    return transaction


def delivery_report(err, message):

    if err is not None:

        print(f"Message delivery failed: {err}")

    else:

        print(
            f"Message delivered to "
            f"{message.topic()} "
            f"[partition {message.partition()}]"
        )


def create_producer(broker):

    config = {
        "bootstrap.servers": broker,
        "client.id": "ethereum-data-replayer"
    }

    return Producer(config)


def publish_transactions(
    producer,
    df,
    topic,
    limit
):

    successful = 0
    failed = 0

    df = df.sort_values(
        "block_timestamp",
        kind="stable"
    )

    if limit is not None:
        df = df.head(limit)

    total = len(df)

    print(f"\nPublishing {total} transactions...")

    for _, row in df.iterrows():

        try:

            transaction = transform_transaction(row)

            json_message = json.dumps(
                transaction,
                ensure_ascii=False
            )

            producer.produce(
                topic=topic,
                key=transaction["hash"],
                value=json_message,
                callback=delivery_report
            )

            successful += 1

            producer.poll(0)

        except BufferError:

            producer.poll(1)

            failed += 1

        except Exception as e:

            print(f"Error processing transaction: {e}")
            failed += 1

    remaining = producer.flush(timeout=60)

    print("\n========== PUBLISHING RESULTS ==========")
    print(f"Successfully queued: {successful}")
    print(f"Processing errors: {failed}")
    print(f"Undelivered messages remaining: {remaining}")


def main():

    parser = argparse.ArgumentParser(
        description="Ethereum Kafka Data Replayer"
    )

    parser.add_argument(
        "--input",
        required=True
    )

    parser.add_argument(
        "--broker",
        default="localhost:9092"
    )

    parser.add_argument(
        "--topic",
        default="raw-tx-stream"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=5
    )

    args = parser.parse_args()

    df = read_dataset(args.input)

    producer = create_producer(args.broker)

    publish_transactions(
        producer,
        df,
        args.topic,
        args.limit
    )


if __name__ == "__main__":
    main()

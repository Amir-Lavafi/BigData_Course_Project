import pandas as pd
import json
import argparse

from datetime import datetime, timezone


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
        raise ValueError(f"Missing required field: {field_name}")

    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(
                f"{field_name} must be an integer, got {value}"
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


def main():

    parser = argparse.ArgumentParser(
        description="Ethereum Transaction JSON Transformer"
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Path to the Parquet dataset"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Number of transactions to transform"
    )

    args = parser.parse_args()

    df = read_dataset(args.input)

    print("\nTransforming transactions...")

    transformed = []

    for _, row in df.head(args.limit).iterrows():
        message = transform_transaction(row)
        transformed.append(message)

    print("\n========== JSON MESSAGES ==========")

    for message in transformed:
        print(json.dumps(message, indent=4))

    output_path = "outputs/sample_messages.jsonl"

    import os
    os.makedirs("outputs", exist_ok=True)

    with open(output_path, "w", encoding="utf-8") as file:
        for message in transformed:
            file.write(
                json.dumps(message, ensure_ascii=False) + "\n"
            )

    print(f"\nSaved {len(transformed)} messages to {output_path}")


if __name__ == "__main__":
    main()

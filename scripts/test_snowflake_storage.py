"""Generate and upload synthetic Parquet data for integration testing."""

from datetime import UTC, datetime
from decimal import Decimal
from io import BytesIO

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

AWS_PROFILE = "cdebite-dev"
AWS_REGION = "eu-central-1"
BUCKET_NAME = "cdebite-datalake-454199085321"
OBJECT_KEY = "raw/_validation/storage_integration_test.parquet"


def main():
    print("=" * 60)
    print("CDEBite S3-to-Snowflake Integration Test")
    print("=" * 60)

    # Define an explicit Parquet schema
    schema = pa.schema([
        ("test_id", pa.int64()),
        ("description", pa.string()),
        ("amount", pa.decimal128(10, 2)),
        ("is_active", pa.bool_()),
        ("created_at", pa.timestamp("us", tz="UTC")),
    ])

    timestamp = datetime.now(UTC)

    # Generate synthetic records
    records = [
        {
            "test_id": 1,
            "description": "Integration test record 1",
            "amount": Decimal("1500.50"),
            "is_active": True,
            "created_at": timestamp,
        },
        {
            "test_id": 2,
            "description": "Integration test record 2",
            "amount": Decimal("2750.75"),
            "is_active": True,
            "created_at": timestamp,
        },
        {
            "test_id": 3,
            "description": "Integration test record 3",
            "amount": Decimal("3200.25"),
            "is_active": False,
            "created_at": timestamp,
        },
    ]

    table = pa.Table.from_pylist(records, schema=schema)

    # Write Parquet data to memory
    buffer = BytesIO()

    pq.write_table(
        table,
        buffer,
        compression="snappy",
    )

    # Establish destination AWS session
    session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    s3 = session.client("s3")

    # Upload synthetic Parquet data
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=OBJECT_KEY,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
        ServerSideEncryption="AES256",
    )

    # Independently verify uploaded object metadata
    response = s3.head_object(
        Bucket=BUCKET_NAME,
        Key=OBJECT_KEY,
    )

    print(f"Records generated: {table.num_rows}")
    print(f"Columns generated: {table.num_columns}")
    print("Compression: SNAPPY")
    print(f"Object size: {response['ContentLength']} bytes")
    print(f"Encryption: {response['ServerSideEncryption']}")
    print(f"S3 location: s3://{BUCKET_NAME}/{OBJECT_KEY}")

    print("\nParquet schema:")
    print(table.schema)

    print("\nPASS: Synthetic Parquet file uploaded successfully.")
    print("=" * 60)


if __name__ == "__main__":
    main()
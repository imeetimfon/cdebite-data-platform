"""Profile CDEBite S3 Parquet source datasets."""

from io import BytesIO

import boto3
import pyarrow.parquet as pq
from botocore.config import Config

AWS_PROFILE = "cde-source"
AWS_REGION = "eu-central-1"
SOURCE_BUCKET = "cde-capstone-project"

SOURCE_DATASETS = {
    "app_events": "cdebite/app_events/",
    "driver_gps_pings": "cdebite/driver_gps_pings/",
}


def main():
    session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    s3 = session.client(
        "s3",
        config=Config(
            connect_timeout=15,
            read_timeout=30,
            retries={
                "max_attempts": 5,
                "mode": "standard",
            },
        ),
    )

    paginator = s3.get_paginator("list_objects_v2")

    grand_total_records = 0

    for dataset, prefix in SOURCE_DATASETS.items():

        print("\n" + "=" * 65)
        print(f"DATASET: {dataset}")
        print("=" * 65)

        total_files = 0
        total_records = 0
        total_bytes = 0

        reference_schema = None
        schema_mismatches = []

        for page in paginator.paginate(
            Bucket=SOURCE_BUCKET,
            Prefix=prefix,
        ):
            for obj in page.get("Contents", []):

                key = obj["Key"]

                if not key.endswith(".parquet"):
                    continue

                response = s3.get_object(
                    Bucket=SOURCE_BUCKET,
                    Key=key,
                )

                body = response["Body"]

                try:
                    file_content = body.read()
                finally:
                    body.close()

                parquet_file = pq.ParquetFile(
                    BytesIO(file_content)
                )

                schema = parquet_file.schema_arrow

                if reference_schema is None:
                    reference_schema = schema

                elif not schema.equals(
                    reference_schema,
                    check_metadata=False,
                ):
                    schema_mismatches.append(key)

                total_files += 1
                total_bytes += obj["Size"]
                total_records += (
                    parquet_file.metadata.num_rows
                )

        if total_files == 0:
            raise RuntimeError(
                f"No Parquet files found for {dataset}"
            )

        print(f"Parquet files: {total_files}")
        print(f"Total records: {total_records:,}")
        print(
            f"Storage size: "
            f"{total_bytes / 1024**2:.2f} MiB"
        )

        print(f"Columns: {len(reference_schema)}")
        print(f"Schema mismatches: {len(schema_mismatches)}")

        print("\nParquet schema:")

        for field in reference_schema:
            print(
                f"  {field.name}: {field.type}"
            )

        grand_total_records += total_records

        if schema_mismatches:
            print("\nSchema mismatch files:")

            for key in schema_mismatches:
                print(f"  - {key}")

            print("Dataset profiling: REVIEW REQUIRED")
        else:
            print("\nDataset profiling: PASS")

    print("\n" + "=" * 65)
    print("S3 PROFILING SUMMARY")
    print("=" * 65)
    print(f"Datasets profiled: {len(SOURCE_DATASETS)}")
    print(f"Total records: {grand_total_records:,}")


if __name__ == "__main__":
    main()
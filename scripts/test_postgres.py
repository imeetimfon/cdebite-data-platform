"""Validate connectivity to the CDEBite PostgreSQL source."""

import json

import boto3
import psycopg
from botocore.config import Config

AWS_PROFILE = "cde-source"
AWS_REGION = "eu-central-1"

PARAMETER_NAME = "/production/supabase/database/credentials"

EXPECTED_TABLES = {
    "users",
    "restaurants",
    "orders",
    "order_items",
    "payments",
    "couriers",
}


def get_database_credentials():
    """Retrieve database credentials from AWS Parameter Store."""

    session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    ssm = session.client(
        "ssm",
        config=Config(
            connect_timeout=15,
            read_timeout=30,
            retries={
                "max_attempts": 5,
                "mode": "standard",
            },
        ),
    )

    response = ssm.get_parameter(
        Name=PARAMETER_NAME,
        WithDecryption=True,
    )

    return json.loads(response["Parameter"]["Value"])


def main():
    credentials = get_database_credentials()

    print("SSM credential retrieval: PASS")

    try:
        with psycopg.connect(
            host=credentials["host"],
            port=5432,
            dbname=credentials["database_name"],
            user=credentials["username"],
            password=credentials["password"],
            sslmode="require",
            connect_timeout=15,
            autocommit=True,
        ) as connection:

            print("PostgreSQL connectivity: PASS")

            with connection.cursor() as cursor:

                cursor.execute(
                    "SET default_transaction_read_only = on"
                )

                cursor.execute("""
                    SELECT current_database(), version();
                """)

                database, version = cursor.fetchone()

                print(f"Database: {database}")
                print(f"Server version: {version}")

                cursor.execute("""
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_type = 'BASE TABLE'
                      AND table_schema NOT IN (
                          'pg_catalog',
                          'information_schema'
                      )
                      AND table_name = ANY(%s)
                    ORDER BY table_schema, table_name;
                """, (sorted(EXPECTED_TABLES),))

                tables = cursor.fetchall()

                print("\nDiscovered CDEBite source tables:")

                for schema, table in tables:
                    print(f"  - {schema}.{table}")

                discovered = {
                    table for _, table in tables
                }

                missing = EXPECTED_TABLES - discovered

                print(
                    f"\nExpected tables: {len(EXPECTED_TABLES)}"
                )

                print(
                    f"Discovered tables: {len(discovered)}"
                )

                if missing:
                    print(f"Missing tables: {sorted(missing)}")
                    print("Source table validation: FAIL")
                    raise SystemExit(1)
                else:
                    print("Source table validation: PASS")

    except psycopg.Error as error:
        print("PostgreSQL validation: FAIL")
        print(f"Error type: {type(error).__name__}")
        print(f"SQLSTATE: {error.sqlstate}")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
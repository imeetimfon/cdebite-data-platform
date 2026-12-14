"""Profile the six CDEBite PostgreSQL source tables."""

import psycopg
from psycopg import sql
from test_postgres import get_database_credentials

SOURCE_SCHEMA = "cde_capstone_project"

SOURCE_TABLES = [
    "users",
    "restaurants",
    "orders",
    "order_items",
    "payments",
    "couriers",
]


def main():
    credentials = get_database_credentials()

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

        total_records = 0

        with connection.cursor() as cursor:
            cursor.execute(
                "SET default_transaction_read_only = on"
            )

            cursor.execute(
                "SET statement_timeout = '60s'"
            )

            print("PostgreSQL connectivity: PASS")
            print(f"Source schema: {SOURCE_SCHEMA}")

            for table in SOURCE_TABLES:
                print("\n" + "=" * 65)
                print(f"TABLE: {SOURCE_SCHEMA}.{table}")
                print("=" * 65)

                # Retrieve the total record count.
                count_query = sql.SQL(
                    "SELECT COUNT(*) FROM {}.{}"
                ).format(
                    sql.Identifier(SOURCE_SCHEMA),
                    sql.Identifier(table),
                )

                cursor.execute(count_query)
                record_count = cursor.fetchone()[0]

                total_records += record_count

                # Retrieve column metadata.
                cursor.execute("""
                    SELECT
                        column_name,
                        data_type,
                        is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = %s
                      AND table_name = %s
                    ORDER BY ordinal_position;
                """, (SOURCE_SCHEMA, table))

                columns = cursor.fetchall()

                print(f"Records: {record_count:,}")
                print(f"Columns: {len(columns)}")

                print(
                    f"\n{'Column':<28}"
                    f"{'Data Type':<28}"
                    f"{'Nullable':<10}"
                )

                print("-" * 65)

                for column, data_type, nullable in columns:
                    print(
                        f"{column:<28}"
                        f"{data_type:<28}"
                        f"{nullable:<10}"
                    )

        print("\n" + "=" * 65)
        print("POSTGRESQL PROFILING SUMMARY")
        print("=" * 65)
        print(f"Tables profiled: {len(SOURCE_TABLES)}")
        print(f"Total records: {total_records:,}")
        print("Source profiling: PASS")


if __name__ == "__main__":
    main()
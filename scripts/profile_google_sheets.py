from google.oauth2 import service_account
from googleapiclient.discovery import build
from test_google_sheets import (
    CREDENTIALS_PATH,
    SCOPES,
    SPREADSHEETS,
)


def main():
    """Profile the four operational Google Sheets."""

    credentials = (
        service_account.Credentials.from_service_account_file(
            str(CREDENTIALS_PATH),
            scopes=SCOPES,
        )
    )

    service = build(
        "sheets",
        "v4",
        credentials=credentials,
    )

    print("=" * 70)
    print("CDEBITE GOOGLE SHEETS DATA PROFILING")
    print("=" * 70)

    for name, spreadsheet_id in SPREADSHEETS.items():

        response = service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range="'Sheet1'",
            valueRenderOption="FORMATTED_VALUE",
        ).execute(num_retries=3)

        values = response.get("values", [])

        print(f"\nDataset: {name}")
        print("-" * 70)

        if not values:
            print("No data found.")
            continue

        headers = values[0]

        records = [
            row for row in values[1:]
            if any(str(cell).strip() for cell in row)
        ]

        print(f"Total records: {len(records)}")
        print(f"Total header columns: {len(headers)}")

        print("\nCOLUMN PROFILE")
        print("-" * 70)

        for index, header in enumerate(headers):

            missing = sum(
                index >= len(row)
                or not str(row[index]).strip()
                for row in records
            )

            missing_pct = (
                missing / len(records) * 100
                if records else 0
            )

            print(
                f"{index + 1:02d}. {header!r:<35} "
                f"Missing: {missing:>5} "
                f"({missing_pct:.2f}%)"
            )

        print(
            "\nDuplicate header names:",
            len(headers) - len(set(headers)),
        )

        print(
            "Records wider than header:",
            sum(len(row) > len(headers) for row in records),
        )

    print("\n" + "=" * 70)
    print("PROFILING COMPLETE")
    print("=" * 70)


if __name__ == "__main__":
    main()
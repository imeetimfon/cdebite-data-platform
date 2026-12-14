from pathlib import Path

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

# Service account credential location
CREDENTIALS_PATH = (
    Path.home()
    / ".config"
    / "cdebite"
    / "secrets"
    / "google-service-account.json"
)

# Read-only API permission scope
SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly"
]

# Source spreadsheet identifiers
SPREADSHEETS = {
    "support_refunds_disputes":
        "1c1ZOTRofBedyLQqUEWBueSXSSHWnuz_pPFF1nu9qH0U",

    "restaurant_commission_contracts":
        "1pc6p-Tbpd_XiZ6kFgW7xDco3lXTyVX6Tk0W7nJcGr50",

    "marketing_campaigns_promos":
        "1A58Cq6ieytI8RyqM2ZFA8FMketbaTN-GQhEbdip6a4g",

    "courier_shifts_incentives":
        "1Lk_hL45Bt5tZaSvz3DK75bbndcwlf2MCv12W0EaBKbo",
}


def main():
    """Validate programmatic access to source spreadsheets."""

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

    print("=" * 60)
    print("CDEBITE GOOGLE SHEETS CONNECTIVITY TEST")
    print("=" * 60)

    successful = 0

    for name, spreadsheet_id in SPREADSHEETS.items():
        print(f"\nDataset: {name}")

        try:
            response = service.spreadsheets().get(
                spreadsheetId=spreadsheet_id,
                fields=(
                    "properties(title),"
                    "sheets(properties(title,sheetId,gridProperties))"
                ),
            ).execute()

            print("Connection: PASS")
            print(
                f"Spreadsheet title: "
                f"{response['properties']['title']}"
            )

            for sheet in response.get("sheets", []):
                properties = sheet["properties"]
                grid = properties.get("gridProperties", {})

                print(f"Tab name: {properties['title']}")
                print(f"Sheet ID: {properties['sheetId']}")
                print(f"Grid rows: {grid.get('rowCount')}")
                print(f"Grid columns: {grid.get('columnCount')}")

            successful += 1

        except HttpError as error:
            print("Connection: FAIL")
            print(f"HTTP status: {error.resp.status}")

    print("\n" + "=" * 60)
    print(f"Successful connections: {successful}/{len(SPREADSHEETS)}")
    print("=" * 60)

    if successful != len(SPREADSHEETS):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
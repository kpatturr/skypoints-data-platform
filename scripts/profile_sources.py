import csv
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

MEMBER_PATH = ROOT / "data/raw/members"

REDEMPTION_PATH = (
    ROOT / "data/raw/redemptions"
)


def profile_members():

    total = 0

    for filename in [
        "AUS.csv",
        "IND.csv",
        "USA.csv"
    ]:

        path = MEMBER_PATH / filename

        with path.open(
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            columns = reader.fieldnames

            count = sum(
                1 for _ in reader
            )

        total += count

        print(f"\nFile: {filename}")
        print(f"Columns: {columns}")
        print(f"Records: {count}")

    print(f"\nTotal member records: {total}")


def profile_redemptions():

    path = (
        REDEMPTION_PATH
        / "redemptions.json"
    )

    with path.open(
        encoding="utf-8"
    ) as file:

        data = json.load(file)

    print("\nRedemption Feed")
    print(
        f"Member ID: {data['member_id']}"
    )
    print(
        f"Feed date: {data['feed_date']}"
    )
    print(
        f"Transactions: "
        f"{len(data['redemptions'])}"
    )


if __name__ == "__main__":

    profile_members()
    profile_redemptions()
"""Split an outlet CSV by the first incidence of master_inova_id."""

import argparse
import csv
from pathlib import Path


def split_csv(input_path: Path, first_output_path: Path, later_output_path: Path) -> None:
    """Write each input row to exactly one output based on master_inova_id."""
    with input_path.open("r", encoding="utf-8-sig", newline="") as input_file:
        reader = csv.reader(input_file)
        header = next(reader, None)
        if not header or not header[0].strip().lower() == "master_inova_id":
            raise ValueError("The first CSV column must be master_inova_id.")

        with (
            first_output_path.open("w", encoding="utf-8-sig", newline="") as first_file,
            later_output_path.open("w", encoding="utf-8-sig", newline="") as later_file,
        ):
            first_writer = csv.writer(first_file)
            later_writer = csv.writer(later_file)
            first_writer.writerow(header)
            later_writer.writerow(header)

            seen_ids = set()
            for row in reader:
                if not row:
                    continue
                if row[0] not in seen_ids:
                    seen_ids.add(row[0])
                    first_writer.writerow(row)
                else:
                    later_writer.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Split a CSV into first-incidence and later-incidence rows."
    )
    parser.add_argument("input_csv", type=Path, help="Input CSV file")
    parser.add_argument(
        "--first-output",
        type=Path,
        help="Output for the first row of each master_inova_id",
    )
    parser.add_argument(
        "--later-output",
        type=Path,
        help="Output for later rows of each master_inova_id",
    )
    args = parser.parse_args()

    first_output = args.first_output or args.input_csv.with_name(
        f"{args.input_csv.stem}_first_incidence.csv"
    )
    later_output = args.later_output or args.input_csv.with_name(
        f"{args.input_csv.stem}_later_incidence.csv"
    )
    split_csv(args.input_csv, first_output, later_output)
    print(f"Wrote {first_output}")
    print(f"Wrote {later_output}")


if __name__ == "__main__":
    main()
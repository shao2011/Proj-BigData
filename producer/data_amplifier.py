"""Synthetic dataset amplifier for US Traffic Accidents scalability benchmarks.

Expands the base 46-column Kaggle US Accidents CSV into larger multi-day
datasets while preserving the exact 46-column header, realistic timestamp
distributions across days, unique accident IDs, and numeric jitter.
"""

import argparse
import csv
import datetime
import os
import random
import sys
from typing import List, Optional

DEFAULT_INPUT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "data", "sample", "2022-09-06.csv")
)


def parse_dt(text: str) -> Optional[datetime.datetime]:
    val = (text or "").strip()
    if not val:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            return datetime.datetime.strptime(val, fmt)
        except ValueError:
            continue
    return None


def amplify_dataset(
    input_path: str,
    output_path: str,
    multiplier: int = 10,
    days: int = 7,
    seed: int = 42,
) -> int:
    """Write `multiplier * len(base_rows)` records preserving 46-column Kaggle schema."""
    if multiplier < 1:
        raise ValueError("multiplier must be >= 1")
    if days < 1:
        raise ValueError("days must be >= 1")

    rng = random.Random(seed)
    with open(input_path, mode="r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        fieldnames = list(reader.fieldnames or [])
        base_rows = list(reader)

    if not fieldnames or not base_rows:
        raise ValueError(f"Input CSV is empty or missing header: {input_path}")

    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    written = 0

    with open(output_path, mode="w", encoding="utf-8", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()

        for batch_idx in range(multiplier):
            day_offset = batch_idx % days
            for row_idx, src in enumerate(base_rows):
                row = dict(src)
                orig_id = (src.get("ID") or f"ROW-{row_idx}").strip()
                row["ID"] = orig_id if batch_idx == 0 else f"{orig_id}-S{batch_idx:04d}"

                start_dt = parse_dt(src.get("Start_Time", ""))
                end_dt = parse_dt(src.get("End_Time", ""))
                jitter_min = rng.randint(-45, 45) if batch_idx > 0 else 0
                delta = datetime.timedelta(days=day_offset, minutes=jitter_min)

                if start_dt is not None:
                    new_start = start_dt + delta
                    row["Start_Time"] = new_start.strftime("%Y-%m-%d %H:%M:%S")
                    if end_dt is not None:
                        duration = max(end_dt - start_dt, datetime.timedelta(minutes=5))
                        row["End_Time"] = (new_start + duration).strftime("%Y-%m-%d %H:%M:%S")

                if batch_idx > 0:
                    # Light jitter on temperature & distance to mimic realistic variation
                    for num_col, spread, decimals in (
                        ("Temperature(F)", 4.0, 1),
                        ("Distance(mi)", 0.15, 2),
                    ):
                        raw_val = (src.get(num_col) or "").strip()
                        if raw_val:
                            try:
                                val = float(raw_val) + rng.uniform(-spread, spread)
                                if num_col == "Distance(mi)":
                                    val = max(0.0, val)
                                row[num_col] = f"{val:.{decimals}f}"
                            except ValueError:
                                pass

                writer.writerow(row)
                written += 1

    return written


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Amplify US Traffic Accidents CSV dataset")
    parser.add_argument("--input", default=DEFAULT_INPUT)
    parser.add_argument("--output", required=True)
    parser.add_argument("--multiplier", type=int, default=10)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def main() -> int:
    args = parse_args()
    count = amplify_dataset(
        input_path=args.input,
        output_path=args.output,
        multiplier=args.multiplier,
        days=args.days,
        seed=args.seed,
    )
    print(f"[data_amplifier] Wrote {count} rows to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

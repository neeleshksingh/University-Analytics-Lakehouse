"""Capture Gold table and quarantine row counts as JSON (and optionally compare two runs)."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.lakehouse import storage
from src.lakehouse.gold import DIMENSIONS, FACTS, MARTS
from src.lakehouse.spark import get_spark, stop_spark

GOLD_TABLES = [*DIMENSIONS, "dim_student", *FACTS, *MARTS]


def collect_counts():
    spark = get_spark("ci_counts")
    counts = {name: storage.read(spark, "gold", name).count() for name in GOLD_TABLES}
    counts["quarantine"] = (
        storage.read(spark, "ops", "quarantine").count()
        if storage.exists(spark, "ops", "quarantine")
        else 0
    )
    stop_spark(spark)
    return counts


def compare_files(first_path, second_path):
    first = json.loads(Path(first_path).read_text())
    second = json.loads(Path(second_path).read_text())
    keys = sorted(set(first) | set(second))
    diffs = [f"  {k}: {first.get(k)} -> {second.get(k)}" for k in keys if first.get(k) != second.get(k)]
    if diffs:
        print("Idempotency check FAILED — counts changed on second pipeline run:")
        print("\n".join(diffs))
        sys.exit(1)
    print(f"Idempotency check passed ({len(keys)} tables verified).")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", nargs="?", help="JSON file path to write counts to")
    parser.add_argument("--compare", nargs=2, metavar=("RUN1", "RUN2"), help="fail if two count JSON files differ")
    args = parser.parse_args()

    if args.compare:
        compare_files(*args.compare)
        return
    if not args.output:
        parser.error("provide an output JSON path or --compare RUN1 RUN2")

    counts = collect_counts()
    Path(args.output).write_text(json.dumps(counts, indent=2, sort_keys=True) + "\n")
    for name, n in counts.items():
        print(f"{name:<30} {n:>10,} rows")


if __name__ == "__main__":
    main()

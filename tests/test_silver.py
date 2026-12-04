from datetime import datetime

from src.lakehouse import storage
from src.lakehouse.dq import apply_rules
from src.lakehouse.silver import latest_rows, save_quarantine


def test_latest_rows_keeps_newest_version(spark):
    rows = [
        (1, "old",   datetime(2026, 1, 1), datetime(2026, 1, 2)),
        (1, "new",   datetime(2026, 1, 5), datetime(2026, 1, 6)),   # newer updated_at wins
        (2, "first", datetime(2026, 1, 3), datetime(2026, 1, 3)),
        (2, "retry", datetime(2026, 1, 3), datetime(2026, 1, 9)),   # same updated_at, ingested later wins
    ]
    df = spark.createDataFrame(rows, "id int, value string, updated_at timestamp, _ingested_at timestamp")

    result = {r["id"]: r["value"] for r in latest_rows(df, "id").collect()}

    assert result == {1: "new", 2: "retry"}


def test_save_quarantine_deduplicates_on_reread(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    bad_payments = spark.createDataFrame([
        (10, "success", -25.0),
        (11, "success", 0.0),
    ], "payment_id int, status string, amount double")

    _, q_run1, _ = apply_rules(bad_payments, "payment", "payment_id", "run1")
    save_quarantine(spark, q_run1)
    first_count = storage.read(spark, "ops", "quarantine").count()
    assert first_count == 2

    # Re-reading the same bad rows in a later run must not add duplicate quarantine entries
    _, q_run2, _ = apply_rules(bad_payments, "payment", "payment_id", "run2")
    save_quarantine(spark, q_run2)
    assert storage.read(spark, "ops", "quarantine").count() == first_count
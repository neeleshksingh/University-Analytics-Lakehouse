from datetime import date, datetime
from decimal import Decimal
import os

from pyspark.sql import functions as F

from src.lakehouse import gold, storage

STUDENT = ("student_id int, roll_no string, first_name string, last_name string, gender string, "
           "admission_year int, program_id int, city string, state string, status string, "
           "updated_at timestamp, is_deleted boolean")


def test_scd2_versions_only_tracked_changes(spark, tmp_path, monkeypatch):
    # Point all storage at a temporary folder, never at your real lake
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    # Day 1: first load
    day1 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(day1, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    # Day 2: student 1 moved city within the same state (tracked); student 2 changed something untracked
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Jamshedpur", "Jharkhand", "active", datetime(2026, 2, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 2, 1), False),
    ], STUDENT)
    storage.write(day2, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    dim = spark.read.format("delta").load(f"{tmp_path}/gold/dim_student")
    asha = dim.filter("student_id = 1").orderBy("valid_from").collect()
    ravi = dim.filter("student_id = 2").collect()

    assert [r["city"] for r in asha] == ["Ranchi", "Jamshedpur"]    # history kept
    assert [r["is_current"] for r in asha] == [False, True]         # only the new one is current
    assert asha[0]["valid_to"] == asha[1]["valid_from"]             # no gap, no overlap
    assert len(ravi) == 1 and ravi[0]["is_current"]                 # untracked change: no new version


def test_new_student_first_version_starts_at_1900(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    # Batch 1: initial student
    day1 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(day1, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    # Batch 2: new student created at 10:00
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2026, 10, "Patna", "Bihar", "active", datetime(2026, 7, 10, 10, 0), False),
    ], STUDENT)
    storage.write(day2, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    # Same-day invoice issued earlier (09:00) must still match student 2's first version
    invoices = spark.createDataFrame(
        [(501, 2, datetime(2026, 7, 10, 9, 0))],
        "invoice_id int, student_id int, issued_at timestamp",
    )
    matched = gold.attach_student_sk(spark, invoices, "issued_at").collect()
    assert len(matched) == 1
    assert matched[0]["student_sk"] is not None

    # Batch 3: later tracked change on student 2 keeps its real change timestamp
    day3 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2026, 10, "Gaya", "Bihar", "active", datetime(2026, 8, 1, 14, 0), False),
    ], STUDENT)
    storage.write(day3, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    ravi = (storage.read(spark, "gold", "dim_student")
            .filter("student_id = 2").orderBy("valid_from").collect())
    assert [r["valid_from"] for r in ravi] == [datetime(1900, 1, 1), datetime(2026, 8, 1, 14, 0)]


def test_deleted_student_tracked_as_scd2_attribute(spark, tmp_path, monkeypatch):
    inc_root = tmp_path / "inc"
    monkeypatch.setattr(storage, "LAKE_ROOT", str(inc_root))

    # Day 1: two active students
    day1 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(day1, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    # (a) Deletion creates a 2nd current version with is_deleted = True; old valid_to = deletion time
    deleted_at = datetime(2026, 3, 15, 16, 30)
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", deleted_at, True),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(day2, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    asha_after_del = (storage.read(spark, "gold", "dim_student")
                      .filter("student_id = 1").orderBy("valid_from").collect())
    assert len(asha_after_del) == 2
    assert [r["is_current"] for r in asha_after_del] == [False, True]
    assert [r["is_deleted"] for r in asha_after_del] == [False, True]
    assert asha_after_del[0]["valid_to"] == deleted_at
    assert asha_after_del[1]["valid_from"] == deleted_at

    # (b) A payment dated after the deletion still gets a student_sk
    after_del_pay = spark.createDataFrame(
        [(901, 1, datetime(2026, 3, 20, 11, 0))],
        "payment_id int, student_id int, paid_at timestamp",
    )
    matched_after_del = gold.attach_student_sk(spark, after_del_pay, "paid_at").collect()
    assert len(matched_after_del) == 1
    assert matched_after_del[0]["student_sk"] == asha_after_del[1]["student_sk"]

    # (d) Full rebuild from scratch vs incremental run give the same current rows for a deleted student
    full_root = tmp_path / "full"
    monkeypatch.setattr(storage, "LAKE_ROOT", str(full_root))
    storage.write(day2, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    compare_cols = ["student_id", "roll_no", "full_name", "program_id", "city", "state",
                    "status", "is_deleted", "is_current", "row_hash"]
    full_curr = (storage.read(spark, "gold", "dim_student")
                 .filter("student_id = 1 AND is_current").select(compare_cols).collect())
    monkeypatch.setattr(storage, "LAKE_ROOT", str(inc_root))
    inc_curr = (storage.read(spark, "gold", "dim_student")
                .filter("student_id = 1 AND is_current").select(compare_cols).collect())
    assert full_curr == inc_curr

    # (c) Re-activation creates a 3rd version (is_deleted = False), and a payment in the deleted gap still joins
    reactivated_at = datetime(2026, 4, 10, 9, 0)
    day3 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", reactivated_at, False),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(day3, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    asha_reactivated = (storage.read(spark, "gold", "dim_student")
                        .filter("student_id = 1").orderBy("valid_from").collect())
    assert len(asha_reactivated) == 3
    assert [r["is_deleted"] for r in asha_reactivated] == [False, True, False]
    assert [r["is_current"] for r in asha_reactivated] == [False, False, True]

    gap_pay = spark.createDataFrame(
        [(902, 1, datetime(2026, 3, 25, 14, 0))],
        "payment_id int, student_id int, paid_at timestamp",
    )
    matched_gap = gold.attach_student_sk(spark, gap_pay, "paid_at").collect()
    assert len(matched_gap) == 1
    assert matched_gap[0]["student_sk"] == asha_reactivated[1]["student_sk"]

    # (e) Running build_dim_student twice with unchanged input adds no rows
    count_before = storage.read(spark, "gold", "dim_student").count()
    gold.build_dim_student(spark)
    assert storage.read(spark, "gold", "dim_student").count() == count_before


def test_migrate_dim_student_in_place_without_false_versions(spark, tmp_path, monkeypatch):
    # Use a relative path (like default LAKE_ROOT="lake") so DeltaCatalog path resolution is exercised
    monkeypatch.setattr(storage, "LAKE_ROOT", os.path.relpath(tmp_path))

    # Build a legacy dim_student table WITHOUT the is_deleted column
    silver_rows = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
    ], STUDENT)
    storage.write(silver_rows, "silver", "student", mode="overwrite")
    legacy_cols = [c for c in gold.STUDENT_COLUMNS if c != "is_deleted"]
    first = gold.student_snapshot(spark).withColumn("valid_from", F.lit("1900-01-01").cast("timestamp"))
    storage.write(gold.with_scd_columns(first).select(legacy_cols), "gold", "dim_student")

    # Running build_dim_student migrates is_deleted = False in place and creates NO duplicate version
    gold.build_dim_student(spark)
    rows = storage.read(spark, "gold", "dim_student").collect()
    assert len(rows) == 1
    assert rows[0]["is_deleted"] is False
    assert rows[0]["is_current"] is True


def test_upgrade_from_closed_deleted_student_does_not_overlap(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))
    deleted_at = datetime(2026, 3, 15, 16, 30)

    # Simulate pre-upgrade state: Silver has a deleted student, and legacy dim_student closed their row
    silver_rows = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", deleted_at, True),
    ], STUDENT)
    storage.write(silver_rows, "silver", "student", mode="overwrite")

    legacy_cols = [c for c in gold.STUDENT_COLUMNS if c != "is_deleted"]
    closed_legacy = (
        gold.with_scd_columns(
            gold.student_snapshot(spark)
            .withColumn("is_deleted", F.lit(False))
            .withColumn("valid_from", F.lit("1900-01-01").cast("timestamp"))
        )
        .withColumn("valid_to", F.lit(deleted_at))
        .withColumn("is_current", F.lit(False))
        .select(legacy_cols)
    )
    storage.write(closed_legacy, "gold", "dim_student")

    # Upgrading must start the new deleted version at deleted_at (not 1900-01-01), avoiding overlap
    gold.build_dim_student(spark)
    versions = (storage.read(spark, "gold", "dim_student")
                .filter("student_id = 1").orderBy("valid_from").collect())
    assert [(r["valid_from"], r["valid_to"], r["is_current"], r["is_deleted"]) for r in versions] == [
        (datetime(1900, 1, 1), deleted_at, False, False),
        (deleted_at, datetime(9999, 12, 31), True, True),
    ]

    # Pre-deletion attendance joins to exactly ONE version (not counted twice)
    att = spark.createDataFrame([(1, datetime(2026, 2, 10, 9, 0))], "student_id int, marked_at timestamp")
    assert gold.attach_student_sk(spark, att, "marked_at").count() == 1


def test_marts_share_data_as_of_from_event_facts_only(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    # Attendance max = 2026-05-20, payment max = 2026-06-10, exam_result has future date 2026-12-20 (ignored)
    tables = {
        "fact_attendance": spark.createDataFrame([
            (20260510, 1, 100, 50, 1, 1, 0),
            (20260520, 1, 100, 50, 1, 0, 0),    # term 1 (ends 2026-05-31): 50% -> not_eligible
            (20260601, 1, 101, 50, 2, 0, 0),    # term 2 (ends 2026-12-15): 0% -> still at_risk!
        ], "date_key int, student_id int, offering_id int, course_id int, term_id int, is_present int, is_excused int"),
        "fact_payment": spark.createDataFrame([
            (20260610, 900, Decimal("2000.00")),
        ], "date_key int, invoice_id int, amount_collected decimal(12,2)"),
        "fact_fee_invoice": spark.createDataFrame([
            (20260115, 900, "INV-1", 1, 1, 1, date(2026, 2, 1), Decimal("5000.00"), "partially_paid"),
        ], ("date_key int, invoice_id int, invoice_no string, student_id int, term_id int, "
            "fee_component_id int, due_date date, amount_due decimal(12,2), invoice_status string")),
        "fact_exam_result": spark.createDataFrame([
            (20261220,),                        # later exam end_date: must NOT advance data_as_of
        ], "date_key int"),
        "dim_student": spark.createDataFrame([
            (1, "R1", "Asha Roy", 10, "active", True, True),
        ], "student_id int, roll_no string, full_name string, program_id int, status string, is_current boolean, is_deleted boolean"),
        "dim_program": spark.createDataFrame([(10, "B.Tech CSE")], "program_id int, program_name string"),
        "dim_course": spark.createDataFrame([(50, "CS101", "Intro CS")], "course_id int, course_code string, course_title string"),
        "dim_term": spark.createDataFrame([
            (1, "Even 2025-26", "2025-26", date(2026, 1, 1), date(2026, 5, 31)),
            (2, "Odd 2026-27", "2026-27", date(2026, 7, 1), date(2026, 12, 15)),
        ], "term_id int, term_name string, academic_year string, start_date date, end_date date"),
        "dim_fee_component": spark.createDataFrame([(1, "Tuition")], "fee_component_id int, fee_name string"),
    }
    monkeypatch.setattr(gold, "gold", lambda spark, name: tables[name])

    assert gold.data_as_of(spark) == date(2026, 6, 10)

    elig = {r["term_id"]: r for r in gold.build_mart_attendance_eligibility(spark).collect()}
    assert elig[1]["is_term_complete"] is True
    assert elig[1]["eligibility_status"] == "not_eligible"
    assert elig[1]["student_is_deleted"] is True
    assert elig[2]["is_term_complete"] is False     # would have been True if exam_result weren't ignored
    assert elig[2]["eligibility_status"] == "at_risk"

    aging = gold.build_mart_fee_aging(spark).collect()
    assert len(aging) == 1
    assert aging[0]["as_of_date"] == date(2026, 6, 10)
    assert aging[0]["student_is_deleted"] is True

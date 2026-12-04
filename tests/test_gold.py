from datetime import date, datetime
from decimal import Decimal

from src.lakehouse import gold, storage

STUDENT = ("student_id int, roll_no string, first_name string, last_name string, gender string, "
           "admission_year int, program_id int, city string, state string, status string, updated_at timestamp")


def test_scd2_versions_only_tracked_changes(spark, tmp_path, monkeypatch):
    # Point all storage at a temporary folder, never at your real lake
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    # Day 1: first load
    day1 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1)),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1)),
    ], STUDENT)
    monkeypatch.setattr(gold, "silver", lambda spark, name: day1)   # feed fake Silver data
    gold.build_dim_student(spark)

    # Day 2: student 1 moved city within the same state (tracked); student 2 changed something untracked
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Jamshedpur", "Jharkhand", "active", datetime(2026, 2, 1)),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 2, 1)),
    ], STUDENT)
    monkeypatch.setattr(gold, "silver", lambda spark, name: day2)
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
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1)),
    ], STUDENT)
    monkeypatch.setattr(gold, "silver", lambda spark, name: day1)
    gold.build_dim_student(spark)

    # Batch 2: new student created at 10:00
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1)),
        (2, "R2", "Ravi", "Sen", "M", 2026, 10, "Patna", "Bihar", "active", datetime(2026, 7, 10, 10, 0)),
    ], STUDENT)
    monkeypatch.setattr(gold, "silver", lambda spark, name: day2)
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
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1)),
        (2, "R2", "Ravi", "Sen", "M", 2026, 10, "Gaya", "Bihar", "active", datetime(2026, 8, 1, 14, 0)),
    ], STUDENT)
    monkeypatch.setattr(gold, "silver", lambda spark, name: day3)
    gold.build_dim_student(spark)

    ravi = (storage.read(spark, "gold", "dim_student")
            .filter("student_id = 2").orderBy("valid_from").collect())
    assert [r["valid_from"] for r in ravi] == [datetime(1900, 1, 1), datetime(2026, 8, 1, 14, 0)]


def test_deleted_student_closes_current_scd2_version(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))
    silver_schema = f"{STUDENT}, is_deleted boolean"

    # Day 1: two active students in Silver
    day1 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", datetime(2026, 1, 1), False),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], silver_schema)
    storage.write(day1, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)

    # Day 2: student 1 is soft-deleted in Silver
    deleted_at = datetime(2026, 3, 15, 16, 30)
    day2 = spark.createDataFrame([
        (1, "R1", "Asha", "Roy", "F", 2024, 10, "Ranchi", "Jharkhand", "active", deleted_at, True),
        (2, "R2", "Ravi", "Sen", "M", 2024, 10, "Patna", "Bihar", "active", datetime(2026, 1, 1), False),
    ], silver_schema)
    storage.write(day2, "silver", "student", mode="overwrite")
    gold.build_dim_student(spark)
    gold.build_dim_student(spark)   # second run is a no-op (doesn't re-insert deleted student)

    dim = storage.read(spark, "gold", "dim_student")
    asha = dim.filter("student_id = 1").collect()
    assert len(asha) == 1
    assert not asha[0]["is_current"]
    assert asha[0]["valid_to"] == deleted_at

    # Historical fact before deletion still joins to the closed version
    fact = spark.createDataFrame(
        [(1, datetime(2026, 2, 1, 12, 0))],
        "student_id int, marked_at timestamp",
    )
    joined = gold.attach_student_sk(spark, fact, "marked_at").collect()
    assert len(joined) == 1
    assert joined[0]["student_sk"] == asha[0]["student_sk"]


def test_marts_share_data_as_of_across_facts(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "LAKE_ROOT", str(tmp_path))

    # Last class (2026-05-20) is before term end (2026-05-31), but a payment exists on 2026-06-10
    tables = {
        "fact_attendance": spark.createDataFrame([
            (20260510, 1, 100, 50, 1, 1, 0),
            (20260520, 1, 100, 50, 1, 0, 0),    # 1/2 = 50% (< 75% threshold)
        ], "date_key int, student_id int, offering_id int, course_id int, term_id int, is_present int, is_excused int"),
        "fact_payment": spark.createDataFrame([
            (20260610, 900, Decimal("2000.00")),
        ], "date_key int, invoice_id int, amount_collected decimal(12,2)"),
        "fact_fee_invoice": spark.createDataFrame([
            (20260115, 900, "INV-1", 1, 1, 1, date(2026, 2, 1), Decimal("5000.00"), "partially_paid"),
        ], ("date_key int, invoice_id int, invoice_no string, student_id int, term_id int, "
            "fee_component_id int, due_date date, amount_due decimal(12,2), invoice_status string")),
        "fact_exam_result": spark.createDataFrame([], "date_key int"),
        "dim_student": spark.createDataFrame([
            (1, "R1", "Asha Roy", 10, "active", True),
        ], "student_id int, roll_no string, full_name string, program_id int, status string, is_current boolean"),
        "dim_program": spark.createDataFrame([(10, "B.Tech CSE")], "program_id int, program_name string"),
        "dim_course": spark.createDataFrame([(50, "CS101", "Intro CS")], "course_id int, course_code string, course_title string"),
        "dim_term": spark.createDataFrame([
            (1, "Even 2025-26", "2025-26", date(2026, 1, 1), date(2026, 5, 31)),
        ], "term_id int, term_name string, academic_year string, start_date date, end_date date"),
        "dim_fee_component": spark.createDataFrame([(1, "Tuition")], "fee_component_id int, fee_name string"),
    }
    monkeypatch.setattr(gold, "gold", lambda spark, name: tables[name])

    assert gold.data_as_of(spark) == date(2026, 6, 10)

    elig = gold.build_mart_attendance_eligibility(spark).collect()
    assert len(elig) == 1
    assert elig[0]["is_term_complete"] is True
    assert elig[0]["eligibility_status"] == "not_eligible"

    aging = gold.build_mart_fee_aging(spark).collect()
    assert len(aging) == 1
    assert aging[0]["as_of_date"] == date(2026, 6, 10)
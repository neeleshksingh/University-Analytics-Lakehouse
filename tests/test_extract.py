from datetime import datetime, timedelta
from types import SimpleNamespace

from sqlalchemy import create_engine, event, select

from src.ingestion.extract import (
    WATERMARK_LOOKBACK,
    build_query,
    incremental_lower_bound,
    record_run,
)
from src.source_db import schema as s


def test_incremental_lower_bound_steps_back_without_changing_saved_watermark(tmp_path):
    last_wm = datetime(2026, 5, 10, 12, 0)
    upper = datetime(2026, 5, 11, 8, 30)

    assert WATERMARK_LOOKBACK == timedelta(days=1)
    assert incremental_lower_bound(last_wm, WATERMARK_LOOKBACK) == datetime(2026, 5, 9, 12, 0)

    # Incremental query uses (last_watermark - lookback, upper_bound]
    inc_ctl = SimpleNamespace(
        load_type="incremental",
        watermark_column="updated_at",
        last_watermark=last_wm,
    )
    inc_query = build_query(s.student, inc_ctl, upper)
    params = inc_query.compile().params
    assert set(params.values()) == {datetime(2026, 5, 9, 12, 0), upper}

    # Full-load tables have no watermark filter
    full_ctl = SimpleNamespace(
        load_type="full",
        watermark_column="updated_at",
        last_watermark=last_wm,
    )
    full_query = build_query(s.department, full_ctl, upper)
    assert full_query.whereclause is None

    # Saved watermark moves to upper_bound (max extracted), never the lookback bound
    etl_db = tmp_path / "etl.sqlite"
    engine = create_engine(f"sqlite:///{tmp_path / 'main.sqlite'}")

    @event.listens_for(engine, "connect")
    def _attach_etl(dbapi_conn, _):
        dbapi_conn.execute(f"ATTACH DATABASE '{etl_db}' AS etl")

    with engine.begin() as conn:
        s.ingestion_control.create(conn)
        conn.execute(s.ingestion_control.insert().values(
            source_table="student",
            load_type="incremental",
            watermark_column="updated_at",
            primary_key="student_id",
            last_watermark=last_wm,
            is_active=True,
        ))

    record_run(engine, "student", "success", 25, new_watermark=upper)
    with engine.connect() as conn:
        saved = conn.execute(
            select(s.ingestion_control.c.last_watermark)
            .where(s.ingestion_control.c.source_table == "student")
        ).scalar()
    assert saved == upper

    # Failed run leaves last_watermark untouched
    record_run(engine, "student", "failed", 0)
    with engine.connect() as conn:
        saved_after_fail = conn.execute(
            select(s.ingestion_control.c.last_watermark)
            .where(s.ingestion_control.c.source_table == "student")
        ).scalar()
    assert saved_after_fail == upper

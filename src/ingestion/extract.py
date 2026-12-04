"""
Incremental extract: copy changed rows from the source database into Parquet files.

    python -m src.ingestion.extract --dry-run   # only show what would be copied
"""
import argparse
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, func, select

from src.source_db import schema as s

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import update

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import BigInteger, Boolean, Date, DateTime, Integer, Numeric, SmallInteger, String

import sys

LAKE = Path("lake/landing")
CHUNK_ROWS = 200_000
WATERMARK_LOOKBACK = timedelta(days=1)


def incremental_lower_bound(last_watermark, lookback=WATERMARK_LOOKBACK):
    """Step back from the saved watermark to catch late-committed rows."""
    return last_watermark - lookback


def read_control_rows(conn):
    """Step 1: read the 'notebook': one row per active source table."""
    ctl = s.ingestion_control
    return conn.execute(
        select(ctl).where(ctl.c.is_active.is_(True)).order_by(ctl.c.source_table)
    ).all()


def build_query(table, control, upper_bound):
    """Step 2: decide which rows to copy for one table."""
    query = select(table)
    if control.load_type == "incremental":
        # Re-reading ~1 day of rows is safe: Silver dedupes per key and MERGE only updates when updated_at is newer.
        watermark_col = table.c[control.watermark_column]
        lower_bound = incremental_lower_bound(control.last_watermark, WATERMARK_LOOKBACK)
        query = query.where(
            watermark_col > lower_bound,
            watermark_col <= upper_bound,
        )

    return query

def arrow_schema(table):
    """The exact Parquet types for a source table, taken from schema.py instead of guessed."""
    fields = []
    for col in table.columns:
        t = col.type
        if isinstance(t, (Integer, SmallInteger, BigInteger)):
            arrow_type = pa.int64()
        elif isinstance(t, Numeric):
            arrow_type = pa.decimal128(t.precision, t.scale)
        elif isinstance(t, Boolean):
            arrow_type = pa.bool_()
        elif isinstance(t, DateTime):
            arrow_type = pa.timestamp("us")
        elif isinstance(t, Date):
            arrow_type = pa.date32()
        elif isinstance(t, String):
            arrow_type = pa.string()
        else:
            raise TypeError(f"No Parquet type mapped for {table.name}.{col.name}: {t!r}")
        fields.append(pa.field(col.name, arrow_type))
    return pa.schema(fields)

def extract_table(conn, table, query, batch_id, run_date):
    """Step 3: copy the query's rows into Parquet files. Returns the number of rows written."""
    folder = LAKE / table.name / f"ingest_date={run_date}" / f"batch_id={batch_id}"
    rows_written = 0
    streaming = conn.execution_options(stream_results=True)

    for part, chunk in enumerate(pd.read_sql(query, streaming, chunksize=CHUNK_ROWS, coerce_float=False)):
        if chunk.empty:
            continue
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"part-{part:04d}.parquet"
        arrow_table = pa.Table.from_pandas(chunk, schema=arrow_schema(table), preserve_index=False)
        pq.write_table(arrow_table, path)
        rows_written += len(chunk)
        if os.environ.get("FAIL_TABLE") == table.name:          # test switch: simulate a crash
            raise RuntimeError(f"simulated failure after writing part {part}")

    return rows_written


def record_run(engine, table_name, status, rows, new_watermark=None):
    """Step 4: update the 'notebook'. The watermark only moves when new_watermark is given."""
    ctl = s.ingestion_control
    values = dict(last_run_status=status, last_run_at=datetime.now(), rows_copied=rows)
    if new_watermark is not None:
        values["last_watermark"] = new_watermark
    with engine.begin() as conn:
        conn.execute(update(ctl).where(ctl.c.source_table == table_name).values(**values))


def main():
    
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    load_dotenv()
    engine = create_engine(os.environ["SOURCE_DB_URL"])

    batch_id = datetime.now().strftime("%Y%m%dT%H%M%S")
    run_date = datetime.now().date()

    with engine.connect() as conn:
        controls = read_control_rows(conn)

    failed = []

    for control in controls:
        table = s.metadata.tables[control.source_table]
        with engine.connect() as conn:
            upper_bound = conn.execute(
                select(func.max(table.c[control.watermark_column]))
            ).scalar()
            if upper_bound is None:                       # empty table: nothing to do
                print(f"{table.name:<22} empty, skipped")
                continue
            query = build_query(table, control, upper_bound)

            if args.dry_run:
                n = conn.execute(select(func.count()).select_from(query.subquery())).scalar()
                print(f"{table.name:<22} would copy {n:,} rows")
                continue

            try:
                n = extract_table(conn, table, query, batch_id, run_date)
            except Exception as error:
                record_run(engine, table.name, "failed", 0)     # Rule 2: watermark NOT moved
                failed.append(table.name)
                print(f"{table.name:<22} FAILED: {error}")
                continue

        record_run(engine, table.name, "success", n, new_watermark=upper_bound)  # Rule 2: only after success
        print(f"{table.name:<22} copied {n:,} rows")

    if failed:
        print(f"\nExtract failed for: {', '.join(failed)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
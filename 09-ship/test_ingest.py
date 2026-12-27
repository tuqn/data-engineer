"""Test tính chất quan trọng nhất của một pipeline: chạy lại an toàn."""
import os
import sys
from datetime import datetime
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

sys.path.insert(0, str(Path(__file__).parents[1] / "01-docker-sql-terraform"))
from ingest import run

DSN = os.getenv("PG_DSN", "postgresql://root:root@postgres:5432/ny_taxi")
TABLE = "test_ingest"


@pytest.fixture(autouse=True)
def clean():
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {TABLE}")
        yield c
        c.execute(f"DROP TABLE IF EXISTS {TABLE}")


def load(tmp_path, rows, partition):
    f = tmp_path / "x.parquet"
    pq.write_table(pa.table({"PickupAt": [datetime(2025, 1, 1)] * rows, "Fare": [1.5] * rows, "Note": [None, *["a,b"] * (rows - 1)]}), f)
    return CliRunner().invoke(run, ["--file", str(f), "--table", TABLE, "--partition", partition, "--dsn", DSN])


def count(c):
    return c.execute(f"SELECT count(*) FROM {TABLE}").fetchone()[0]


def test_rerun_does_not_duplicate(tmp_path, clean):
    for _ in range(2):
        assert load(tmp_path, 3, "2025-01").exit_code == 0
    assert count(clean) == 3


def test_partitions_are_independent(tmp_path, clean):
    load(tmp_path, 3, "2025-01")
    load(tmp_path, 2, "2025-02")
    load(tmp_path, 5, "2025-01")  # backfill tháng 1 không được đụng tháng 2
    assert count(clean) == 7


def test_failure_keeps_old_data(tmp_path, clean):
    load(tmp_path, 3, "2025-01")
    clean.execute(f"ALTER TABLE {TABLE} ADD CONSTRAINT max_fare CHECK (fare < 1) NOT VALID")
    assert load(tmp_path, 4, "2025-01").exit_code != 0
    assert count(clean) == 3  # DELETE đã rollback cùng COPY lỗi

"""Module 1: Parquet -> Postgres, idempotent theo (bảng, tháng).

Khác bản của khoá học (pandas.to_sql + if_exists='replace'):
  * COPY thay vì INSERT: nhanh hơn hàng chục lần.
  * delete + insert trong 1 transaction: chạy lại bao nhiêu lần cũng ra cùng kết quả, không nhân đôi dòng.
"""
import io
import os

import click
import psycopg
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from psycopg import sql

PG_TYPES = [
    (pa.types.is_timestamp, "timestamp"),
    (pa.types.is_integer, "bigint"),
    (pa.types.is_floating, "double precision"),
]


def pg_type(t):
    return next((name for match, name in PG_TYPES if match(t)), "text")


@click.command()
@click.option("--file", "path", required=True, help="File parquet nguồn")
@click.option("--table", required=True)
@click.option("--partition", required=True, help="Nhãn lô, ví dụ 2025-11. Chạy lại cùng nhãn = ghi đè lô đó")
@click.option("--dsn", default=lambda: os.getenv("PG_DSN", "postgresql://root:root@postgres:5432/ny_taxi"))
def run(path, table, partition, dsn):
    pf = pq.ParquetFile(path)
    schema = pf.schema_arrow
    tbl = sql.Identifier(table)
    cols = [f.name.lower() for f in schema]
    ddl = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(pg_type(f.type))) for c, f in zip(cols, schema)
    )
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:  # hết khối with mới commit; lỗi thì rollback
        cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({}, _partition text)").format(tbl, ddl))
        cur.execute(sql.SQL("DELETE FROM {} WHERE _partition = %s").format(tbl), (partition,))
        deleted, total = cur.rowcount, 0
        copy_sql = sql.SQL("COPY {} ({}, _partition) FROM STDIN (FORMAT csv)").format(
            tbl, sql.SQL(", ").join(map(sql.Identifier, cols))
        )
        with cur.copy(copy_sql) as copy:
            for batch in pf.iter_batches(100_000):  # stream từng lô, không nạp cả file vào RAM
                batch = batch.append_column("_partition", pa.array([partition] * len(batch)))
                buf = io.BytesIO()
                pacsv.write_csv(batch, buf, pacsv.WriteOptions(include_header=False))
                copy.write(buf.getvalue())
                total += len(batch)
    print(f"{table}[{partition}]: xoá {deleted:,} dòng cũ, nạp {total:,} dòng")


if __name__ == "__main__":
    run()

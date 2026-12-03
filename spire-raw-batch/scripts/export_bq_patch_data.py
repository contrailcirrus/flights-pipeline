#!/usr/bin/env python3
"""One-off export of a BigQuery table into one Parquet file per 5-minute block.

Reads one hour at a time through the BigQuery Storage Read API and writes
gs://BUCKET/PREFIX/YYYYMMDD-HHMMSS.pq for every 5-minute block (empty file if no rows).

    pip install google-cloud-bigquery google-cloud-bigquery-storage pyarrow
    python export_bq_patch_data.py myproj.mydataset.mytable some/prefix my-bucket
"""
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyarrow import fs
from google.cloud import bigquery, bigquery_storage_v1
from google.cloud.bigquery_storage_v1 import types

TS_COL = "_timestamped"
BLOCK = timedelta(minutes=5)
CHUNK = timedelta(hours=1)
WORKERS = 16  # parallel read streams and parallel block writers

table_id, prefix, bucket = sys.argv[1], sys.argv[2].strip("/"), sys.argv[3].removeprefix("gs://").strip("/")
out = f"{bucket}/{prefix}" if prefix else bucket
gcs = fs.GcsFileSystem()
project, dataset, table = table_id.split(".")
parent = f"projects/{project}"
table_path = f"projects/{project}/datasets/{dataset}/tables/{table}"

bq = bigquery.Client(project=project)
read_client = bigquery_storage_v1.BigQueryReadClient()
pool = ThreadPoolExecutor(WORKERS)

kind = next(f.field_type for f in bq.get_table(table_id).schema if f.name == TS_COL)
row = next(iter(bq.query(f"SELECT MIN(`{TS_COL}`) AS mn, MAX(`{TS_COL}`) AS mx FROM `{table_id}`").result()))
start = row.mn.replace(minute=0, second=0, microsecond=0)
end = row.mx


def open_session(restriction=None):
    opts = types.ReadSession.TableReadOptions(row_restriction=restriction) if restriction else None
    return read_client.create_read_session(
        parent=parent,
        read_session=types.ReadSession(table=table_path, data_format=types.DataFormat.ARROW, read_options=opts),
        max_stream_count=WORKERS,
    )


def write_block(tbl, blocks, b):
    if tbl is None:
        part = schema.empty_table()
    else:
        part = tbl.filter(pc.equal(blocks, pa.scalar(b, type=blocks.type))).sort_by(TS_COL).drop_columns(TS_COL)
    pq.write_table(part, f"{out}/{b:%Y%m%d-%H%M%S}.pq", filesystem=gcs, compression="gzip")


# Schema for empty files. Opening a session is free; only reading rows is billed.
schema = pa.ipc.read_schema(pa.py_buffer(open_session().arrow_schema.serialized_schema))
schema = schema.remove(schema.get_field_index(TS_COL))

t = start
while t <= end:
    print("Reading data for timestamp: ", t, flush=True)
    session = open_session(
        f"`{TS_COL}` >= {kind} '{t:%Y-%m-%d %H:%M:%S}' "
        f"AND `{TS_COL}` < {kind} '{t + CHUNK:%Y-%m-%d %H:%M:%S}'"
    )
    if session.streams:
        parts = pool.map(lambda s: read_client.read_rows(s.name).to_arrow(session), session.streams)
        tbl = pa.concat_tables(parts)
        blocks = pc.floor_temporal(tbl[TS_COL], multiple=5, unit="minute")
    else:
        tbl = blocks = None

    block_starts = [t + i * BLOCK for i in range(CHUNK // BLOCK)]
    list(pool.map(lambda b: write_block(tbl, blocks, b), block_starts))

    print(f"{t:%Y-%m-%d %H:%M}  rows={tbl.num_rows if tbl is not None else 0:,}", flush=True)
    t += CHUNK
# Daily exports of the Prompt Products Database

```{abstract}
This note describes how the Prompt Products Database (PPDB) will provide its data for bulk download, through a daily export of new and updated records and a one-time full export of earlier data.
```

## Overview

After promotion, the set of records which were added or changed should be exported to cloud storage so that it can be retrieved using the download service described in [DMTN-353](https://dmtn-353.lsst.io/).

The internal DIA tables get two new timestamp columns, `_created_at` and `_updated_at`.
Promotion sets them on every row it inserts or updates, and the export selects rows by those columns.

BigQuery change history (`CHANGES()`) isn't used.
It only keeps changes for the 7-day time travel window, so an export could never be regenerated or fixed after that.
The timestamp columns are part of the data, so any day's export can be regenerated at any time.

## Tables

The export covers the three internal DIA tables that promotion writes: `DiaObject`, `DiaSource` and `DiaForcedSource`.

The SSO tables are out of scope for now.
Whether they should be exported, for example when they're reloaded, still needs to be clarified.

## Timestamp columns

Two `TIMESTAMP` columns, `_created_at` and `_updated_at`, are added to the three internal DIA tables.
The dataset builder in `dax_ppdb` adds them when it creates the tables in `ppdb-cli create-datasets`.
For the tables that already exist, they're added with `ALTER TABLE ... ADD COLUMN` in each environment.
Existing rows have NULL in both columns, which is fine, since the full export covers them.
The columns are not shown in the `ppdb_public` views.

Promotion records its start time in UTC, with microsecond precision, and passes it as a query parameter to every statement that writes rows.
Every row from one promotion therefore gets the same value, which can be matched against the promotion log.
An insert sets both `_created_at` and `_updated_at` to the promotion start time, while an update sets only `_updated_at`.
A row is thus an insert when `_created_at = _updated_at`, and an update when the two differ.

Every statement that changes rows must set `_updated_at`, or the change never reaches an export.
Today these statements are the inserts of new rows, the statement that fills in `validityEndMjdTai` on the previous version of a DiaObject, and the `MERGE` of the APDB update records.
Any manual fix or backfill must set it too.

## Columns and DiaObject versions

Each table is exported with the columns the `ppdb_public` views show, plus `_created_at` and `_updated_at`.
Internal columns like `geo_point` are left out.
The export reads from the internal tables rather than the views.

`DiaObject` is exported from the complete internal table, with every version, and also includes `validityEndMjdTai`.
A version closed by a promotion appears in that promotion's export as an updated row, next to the new version.

## Deletions

Deleted records are out of scope for now.
Promotion doesn't delete rows from the internal DIA tables, so the export only writes new and updated rows.
If deletes are ever needed, they'd be a flag on the row, which is an update and is exported like any other.

## Running the export

The export is a Cloud Run function, `export_public_diff` in `ppdb-cloud-functions`, triggered by Pub/Sub like `stage_chunk` and `load_sso`.
It can move to a Cloud Run job later if exports ever take too long for a function.

After a successful promotion, `promote_chunks` publishes one message to the shared `promotion-succeeded` topic added in [DM-56233](https://rubinobs.atlassian.net/browse/DM-56233).
This export has its own subscription to that topic, `export-public-diff`, next to the one for the DM-56233 export.
Each subscriber reads the fields it needs from the message, and the daily export adds the promotion start time to it.
If no chunks were promoted, no message is sent, so no export runs.
If publishing fails, the promotion doesn't fail, since it's already saved.
Instead, `promote_chunks` logs an ERROR, which reaches Sentry, and the message is sent again by hand.

Each export covers one UTC date, the date of the promotion start time, and selects every row whose `_created_at` or `_updated_at` falls on that date.
Exports are grouped by publication (promotion) date, not by observation night, since observation times are columns in the rows.
Promotion runs once per day.
If it runs again on the same day, for example after a failure, the second export replaces that day's export and includes the rows from both promotions.
Exporting a date again is safe: if rows from that date have changed since, the new export has their current values.
A failed export doesn't affect promotion.
The export isn't meant to be run from the console.

## File structure

Each export is a single ZIP file in a folder named for the UTC date of the promotion start time, in ISO format with dashes: `gs://ppdb-<env>-public-export/<YYYY-MM-DD>/export.zip`.
One export is stored per day.

```
gs://ppdb-<env>-public-export/
  2026-12-02/
    export.zip
      DiaObject.parquet
      DiaSource.parquet
      DiaForcedSource.parquet
      manifest.json
```

The folder names sort in date order as plain text, so consumers can apply the exports in folder name order.

Each table is one Parquet file with the columns described above.
A table with no rows that day still gets a file, with its schema and no rows.
The Parquet compression codec is configurable, with Snappy as the default for the widest compatibility with readers.
The codec isn't recorded in the manifest, since each Parquet file records its own codec and readers pick it up automatically.

The Parquet files are kept in the ZIP without compression (stored mode), since they're already compressed.
Each file sits in the ZIP byte for byte, so a client can read one table straight out of the ZIP with HTTP range requests.

The export doesn't use `EXPORT DATA`, which writes a varying number of files per table.
Instead, it runs a query for each table, streams the results through the BigQuery Storage Read API, and writes them with `pyarrow.parquet.ParquetWriter` into the ZIP, which is streamed to Cloud Storage as it's written.
Memory use stays small whatever the size of the tables.
`export.zip` only appears once it's complete: if the export fails, the upload is abandoned and no object is created.

The download service places three requirements on this layout.
It must be able to build an export's path from its date, so the folder name is an ISO date rather than a Unix timestamp.
Users download each export as a single file, so the export is one ZIP file.
ZIP is used instead of tar because a client can fetch individual members of a ZIP file with HTTP range requests, which isn't possible with tar.

## Manifest

`manifest.json` is the last file in the ZIP, for example:

```json
{
  "manifest_version": 1,
  "type": "diff",
  "date": "2026-12-02",
  "schema_version": "9.0.0",
  "exported_at": "2026-12-02T22:41:07.512830+00:00",
  "files": [
    {
      "name": "DiaObject.parquet",
      "table": "DiaObject",
      "row_count": 51234,
      "size_bytes": 18734562,
      "sha256": "3b4f9c..."
    },
    {
      "name": "DiaSource.parquet",
      "table": "DiaSource",
      "row_count": 120345,
      "size_bytes": 40211876,
      "sha256": "a91e07..."
    },
    {
      "name": "DiaForcedSource.parquet",
      "table": "DiaForcedSource",
      "row_count": 830112,
      "size_bytes": 112908344,
      "sha256": "6c2d55..."
    }
  ]
}
```

The `manifest_version` field is the version of the manifest's own layout, so consumers can tell when its fields change.
The `type` field is `diff` for a daily export and `full` for the full export.
The `date` field is the UTC date the export covers, or for the full export, the date of its folder.
The `schema_version` field is the PPDB schema version from `sdm_schemas`, read through `dax_ppdb`, so consumers know when the columns change.
The `exported_at` field records when the export was written, and uses the same field name as in the other manifests.
A regenerated export has the same `date` and a new `exported_at`.

The `files` list has one entry per file in the ZIP, with its name, its table, its row count, its size in bytes and its SHA-256 checksum.
The checksum is computed while the file is streamed, so nothing is read twice.
It's needed because Cloud Storage's checksums only cover the ZIP as a whole.
Column lists are left out, since each Parquet file has its own schema.

## Full export

The full export of all records up to the start of the daily exports is done once in each environment with a one-off script, between two promotions.
It bootstraps the full database.
It's generated by hand, uses the same layout with a manifest of type `full`, and goes in a folder dated the day before the first daily export.
The daily exports then add onto it.

The full export holds every row with a NULL `_created_at`.
A NULL `_created_at` means the row existed before the timestamp columns were added, that is, before the daily exports began.
Existing rows aren't backfilled with a made-up date.
Every row with a `_created_at` is in the daily export for the day it was created.

An old row that's updated later keeps its NULL `_created_at` and gets an `_updated_at`.
It appears in the daily export for that day, because the export selects on either column.
Neither the export nor consumers should filter on `_created_at` alone, or those updates would be lost.

There are no per-day exports for the data before the full export.
Past publication days can't be reconstructed, since existing rows don't record when they were promoted, and updated values were overwritten.

## Failures

As in `load_sso`, every export error is treated as permanent.
The function logs an ERROR, which reaches Sentry, and returns, so the message is acknowledged and not delivered again.
Pub/Sub still delivers a message again after a crash or a timeout, and after too many attempts, the message goes to a dead-letter topic, `export-public-diff-dlt`.

An export only ever writes its own date's `export.zip`.
Exporting a date again replaces that file, and never touches another date's folder.
For now, a failure that doesn't clear on its own is handled by calling the function by hand with `gcloud` for that date, not through Pub/Sub.
This works for any past date.

## Bucket

The existing `ppdb-<env>-export` bucket is renamed to `ppdb-<env>-public-export` in `gcs.tf` in `idf_deploy`.
The bucket is empty in every environment, so the rename loses nothing.
The `export_public_diff` function's service account is granted `roles/storage.objectAdmin` on the bucket.
There are no read grants for now, since they come with the download service.
There is also no lifecycle rule, because consumers need the full export and every diff after it.

## Open questions

The first open question is coordination with the download service.
Its requirements for the folder name and the single ZIP download are described in the file structure section above.
The ZIP file's name (`export.zip` above) is still open.
The download service isn't covered by this note, and there's no ticket for it yet.

The second open question, not yet decided, is how to enforce one promotion at a time.
The folder names rely on promotions running one at a time, but nothing enforces this now, and Cloud Run has no setting that limits a job to one execution at a time.
For now it's assumed: promotion is scheduled once a day, and only a controlled service account can launch it by hand.
One idea for enforcing it is a Postgres advisory lock in the chunk tracking database.
Promotion would take the lock at startup with `pg_try_advisory_lock` on a dedicated connection held for the whole run, and exit with an ERROR if another promotion holds it.
The lock is released automatically when the connection closes, including on a crash.
However, if the connection drops partway through a run, the lock is lost while that run continues.

## Appendix: export sketch

The following sketch shows the export for one day: one Parquet file per table streamed into a single ZIP (stored mode), and the ZIP streamed into Cloud Storage.
It hasn't been run yet.

```python
import hashlib
import io
import json
import zipfile
from datetime import date, datetime, timezone

import pyarrow.parquet as pq
from google.cloud import bigquery, bigquery_storage, storage

TABLES = ["DiaObject", "DiaSource", "DiaForcedSource"]


class HashingWriter(io.RawIOBase):
    """Pass bytes through to another stream, keeping their SHA-256 and size."""

    def __init__(self, stream):
        self._stream = stream
        self.sha256 = hashlib.sha256()
        self.size_bytes = 0

    def writable(self):
        return True

    def write(self, data):
        self._stream.write(data)
        self.sha256.update(data)
        self.size_bytes += len(data)
        return len(data)


def export_day(
    project,
    dataset,
    bucket_name,
    export_date: date,
    columns,
    schema_version,
    compression="snappy",
):
    bq_client = bigquery.Client(project=project)
    read_client = bigquery_storage.BigQueryReadClient()
    gcs_client = storage.Client(project=project)

    blob = gcs_client.bucket(bucket_name).blob(f"{export_date.isoformat()}/export.zip")
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("export_date", "DATE", export_date)]
    )
    files = []

    # The ZIP is streamed to Cloud Storage as it's written. On an exception,
    # BlobWriter.__exit__ calls terminate(), so no object is created.
    with (
        blob.open("wb", chunk_size=64 * 1024 * 1024, content_type="application/zip") as gcs_file,
        zipfile.ZipFile(gcs_file, "w", compression=zipfile.ZIP_STORED) as zip_file,
    ):
        for table in TABLES:
            sql = f"""
                SELECT {", ".join(columns[table])}
                FROM `{project}.{dataset}.{table}`
                WHERE DATE(_created_at) = @export_date OR DATE(_updated_at) = @export_date
            """
            rows = bq_client.query(sql, job_config=job_config).result()
            name = f"{table}.parquet"

            # force_zip64 because the file's size isn't known in advance.
            with zip_file.open(name, "w", force_zip64=True) as member:
                out = HashingWriter(member)
                if rows.total_rows == 0:
                    # Write an empty file that still has the table's schema.
                    pq.write_table(rows.to_arrow(), out, compression=compression)
                else:
                    writer = None
                    for batch in rows.to_arrow_iterable(bqstorage_client=read_client):
                        if writer is None:
                            writer = pq.ParquetWriter(out, batch.schema, compression=compression)
                        writer.write_batch(batch)
                    writer.close()

            files.append(
                {
                    "name": name,
                    "table": table,
                    "row_count": rows.total_rows,
                    "size_bytes": out.size_bytes,
                    "sha256": out.sha256.hexdigest(),
                }
            )

        manifest = {
            "manifest_version": 1,
            "type": "diff",
            "date": export_date.isoformat(),
            "schema_version": schema_version,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "files": files,
        }
        zip_file.writestr("manifest.json", json.dumps(manifest, indent=2))
```

The manifest is a plain dict in the sketch.
In `dax_ppdb` it would be a Pydantic model, with `manifest_version` fixed in the model.
The `columns` argument stands in for the view columns plus `_created_at` and `_updated_at`, which would come from the schema.
The `compression` argument is the configurable Parquet codec, Snappy by default.

Several things remain to be checked in dev.
The first is that pyarrow can write Parquet to a stream that can't report its position, such as the ZIP member.
The second is whether a large `DiaForcedSource` day fits in the 9-minute limit for Pub/Sub-triggered functions.
The last is that the column types read back as expected.

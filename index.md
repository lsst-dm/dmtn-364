# Daily exports of the Prompt Products Database

```{abstract}
This note describes how the Prompt Products Database (PPDB) will provide its data for bulk download, through a daily export of new and updated records and a one-time full export of earlier data.
```

## System overview

The PPDB is held in BigQuery.
Data from the Alert Production Database (APDB) is staged in chunks and then added to the PPDB by promotion, a Cloud Run job that runs once a day.
Promotion merges the staged chunks into the internal tables in the `ppdb_internal` dataset.
These tables are the source of truth and keep the full history.
It then rebuilds the `ppdb_public` dataset, which users query through TAP.
In `ppdb_public`, `DiaObject` is a table holding only the current version of each object, and the other tables are views of the internal tables.
The TAP service determines which columns are accessible to users.

Promotion changes the internal DIA tables in three ways:

1. Inserting new rows into the DIA tables (`DiaObject`, `DiaSource` and `DiaForcedSource`).
2. Filling in `validityEndMjdTai` on the previous version of a DiaObject when a new version arrives.
3. Merging the [update records](https://github.com/lsst/dax_apdb/blob/main/python/lsst/dax/apdb/apdbUpdateRecord.py) from the APDB into existing rows.

In `ppdb_internal`, `DiaObject` keeps every version, with `validityEndMjdTai` NULL for the current one.
The user-facing `ppdb_public.DiaObject` shows only the versions with an open validity interval, that is, those whose `validityEndMjdTai` is NULL.

After each successful promotion, a message is published to the `promotion-succeeded` Pub/Sub topic, to which other processes may subscribe.
The export described in [DM-56233](https://rubinobs.atlassian.net/browse/DM-56233) already uses it.

## Problem statement

After each promotion, the records which were added or changed should be exported to cloud storage for retrieval by the download service described in [DMTN-353](https://dmtn-353.lsst.io/).
Assuming that the daily exports are not backfilled, users who wish to reconstruct the full dataset will need one full copy of the data from which to start, and then each day's new and updated records.

### Requirements

Any day's export must be able to be regenerated at any time, so that an export that failed can still be produced long after the day it covers.

### Download service requirements

The following requirements come from [DMTN-353](https://dmtn-353.lsst.io/) and related discussions.

1. The download service should be able to build an export's path from its date.
2. The date should use the ISO format with dashes, `YYYY-MM-DD`, and should be in UTC.
3. Users should be able to download each export as a single file. BigQuery writes several files per table, so the export should be packaged as one archive file.
4. The archive should be a ZIP file.

### Limitations of the current system

The current system has four limitations that affect the export:

1. The PPDB doesn't record when each row was promoted.
2. It doesn't record when a row was updated. Updates don't change any of the existing timestamp columns.
3. The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it. Promotion can come days after processing, because of replication lag, a chunk that fails to stage, or a stuck chunk holding back later ones, since promotion is ordered. An export that selected rows by these columns would miss late rows for good, since the export for their date would already have run.
4. BigQuery change history (`CHANGES()`) only keeps changes for the 7-day time travel window, so an export relying only on this feature could never be regenerated or fixed after that.

The export therefore needs new timestamp columns written by promotion.
Past publication days also can't be easily reconstructed, so the data that's already in the PPDB won't have per-day exports.
The only way to divide existing rows by day would be one of the MJD TAI timestamp columns, and days divided that way would mean something different from the daily exports and would hold only each row's current values.

### Scope

The export covers the three internal DIA tables that promotion writes: `DiaObject`, `DiaSource` and `DiaForcedSource`.
The SSO tables are out of scope for now (see the open questions below).

Deleted records are also out of scope for now.
Promotion doesn't delete rows from the internal DIA tables, so the export only writes new and updated rows.
If deletes are ever needed, they'd likely be implemented as a flag on the row, which is an update and is exported like any other.

## Proposed solution

Promotion marks every row it inserts or updates with two new timestamp columns.
After each promotion, a Cloud Run function selects that day's new and updated rows by those columns and writes them to Cloud Storage as one ZIP file, holding a Parquet file per table and a manifest.
A one-time full export provides the data published before the daily exports start.
Users who wish to reconstruct the full dataset download the full export and then apply each daily export in date order.

### What a daily export represents

A daily export holds the data published on a given day: the rows that day's promotion created or updated.
It's a way to keep a copy of the PPDB up to date, not a scientific grouping of the data.
The date is the UTC date of the promotion, and it doesn't necessarily correspond to `dayObs`, an observing night or any other astronomical concept.
A day's export can hold rows from observations made days earlier, and updated rows from much earlier.
Users who need the data from a given night can select it using the observation time columns in the rows.

Promotion is currently scheduled at 22:30 UTC, early evening in Chile before observing starts, so a night's data normally lands in a single export.
Grouping by observation time in UTC would split nights instead, since UTC midnight falls during the Chilean night.

### Timestamp columns

Two `TIMESTAMP` columns, `_created_at` and `_updated_at`, are added to the three internal DIA tables.
The dataset builder in `dax_ppdb` ([`InternalDatasetBuilder`](https://github.com/lsst/dax_ppdb/blob/main/python/lsst/dax/ppdb/bigquery/schema/dataset_builder.py)) adds them when it creates the tables in `ppdb-cli create-datasets`.
For the tables that already exist, they're added with `ALTER TABLE ... ADD COLUMN` in each environment.
Existing rows have NULL in both columns, which is fine, since the full export covers them.
The columns are not shown in the `ppdb_public` views.
Unlike BigQuery change history, the timestamps are kept with each row for as long as the row exists, so any day's export can be regenerated at any time.

Promotion records its start time in UTC, with microsecond precision, and passes it as a query parameter to every statement that writes rows.
Every row from one promotion therefore gets the same value, which can be matched against the promotion log.
An insert sets both `_created_at` and `_updated_at` to the promotion start time, while an update sets only `_updated_at`.
A row is thus an insert when `_created_at = _updated_at`, and an update when the two differ.

Strictly, `_updated_at` alone would be enough to select each day's rows.
`_created_at` lets consumers tell inserts from updates, and records when each row was first published.
A flag set by promotion, such as `is_insert`, wouldn't work as well, since a regenerated export would read the flag's current value rather than its value on the day being exported.
A row that existed before the columns were added and is updated later has a NULL `_created_at`, and counts as an update.

Within a day's export, a row is an insert if its `_created_at` falls on the export date, and an update otherwise.
This test is relative to the export date, so it stays correct when a row is updated again later, or when a second promotion on the same day updates a row the first one inserted.
The export could add it as a column with a query such as:

```sql
SELECT
  *,
  CASE
    WHEN DATE(_created_at) = @export_date THEN 'insert'
    ELSE 'update'
  END AS _change_type
FROM `ppdb_internal.DiaSource`
WHERE DATE(_created_at) = @export_date
   OR DATE(_updated_at) = @export_date
```

A NULL `_created_at` makes the `WHEN` condition NULL, so those rows fall through to `'update'`.

Every statement that changes rows must set `_updated_at`, or the change never reaches an export.
Today these statements are the inserts of new rows, the statement that fills in `validityEndMjdTai` on the previous version of a DiaObject, and the `MERGE` of the APDB update records.
Any manual fix or backfill must set it too.

A rebuild of the PPDB must preserve `_created_at` and `_updated_at`, for example by saving each row's primary key and both columns beforehand and restoring them afterwards.
Otherwise every row would get the rebuild's promotion time, and the rebuild would have to be treated as a new baseline with a new full export.

### Columns and DiaObject versions

Each table is exported with the columns available to users in TAP, as described in `TAP_SCHEMA`, plus `_created_at` and `_updated_at`.
These columns may also be specified by the Felis schema in `sdm_schemas`.
Whether the Felis schema would be used to generate the export's schema or only to check it hasn't been decided.
The export reads from the internal tables rather than the `ppdb_public` views.

`DiaObject` is exported from the complete internal table, with every version, and also includes `validityEndMjdTai`.
A version closed by a promotion appears in that promotion's export as an updated row, next to the new version.

### Running the export

The export is a Cloud Run function, `export_public_diff` in `ppdb-cloud-functions`, triggered by Pub/Sub like `stage_chunk` and `load_sso`.
It can move to a Cloud Run job later if exports ever take too long for a function.

After a successful promotion, `promote_chunks` publishes a message with the promotion start time to the `promotion-succeeded` topic.
The export receives it through its own subscription, `export-public-diff`.
If no chunks were promoted, no message is sent and no export runs.

Each export covers one UTC date, the date of the promotion start time, and selects every row whose `_created_at` or `_updated_at` falls on that date.
Promotion runs once per day.
If it runs again on the same day, for example after a failure, the second export replaces that day's export and includes the rows from both promotions.
A regenerated export isn't an exact copy of the original.
Each row keeps only the time of its latest change, so a row updated on one day and again on a later day no longer matches the earlier day.
A regenerated export of the earlier day leaves that row out, unless the row was created that day, and every row it does include has its current values.
Consumers still end up with the correct data, since the row is in the later day's export with its latest values, so applying the exports in date order produces the current state of the PPDB.
What can't be reproduced is exactly what was published on a past day.
The original `export.zip` is the only record of that.
A failed export doesn't affect promotion.
The export isn't meant to be run from the console.

### File structure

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

### Manifest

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

- `manifest_version`: the version of the manifest's own layout, so consumers can tell when its fields change.
- `type`: `diff` for a daily export and `full` for the full export.
- `date`: the UTC date the export covers, or for the full export, the date of its folder.
- `schema_version`: the PPDB schema version from `sdm_schemas`, read through `dax_ppdb`, so consumers know when the columns change.
- `exported_at`: when the export was written, using the same field name as in the other manifests. A regenerated export has the same `date` and a new `exported_at`.

The `files` list has one entry per file in the ZIP, with its name, its table, its row count, its size in bytes and its SHA-256 checksum.
The checksum is computed while the file is streamed, so nothing is read twice.
It's needed because Cloud Storage's checksums only cover the ZIP as a whole.
Column lists are left out, since each Parquet file has its own schema.

### Full export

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

No table is over 10 GB at present, so the full export should be under 30 GB.
Later, a fresh full export could be produced periodically, for example monthly, so that new users wouldn't need to download every daily export since the start.

### Failures

Every export error is treated as permanent.
The function logs an ERROR and returns, so the message is acknowledged and not delivered again.
Pub/Sub still delivers a message again after a crash or a timeout, and after too many attempts, the message goes to a dead-letter topic, `export-public-diff-dlt`.

An export only ever writes its own date's `export.zip`, and never touches another date's folder.
For now, a failure that doesn't clear on its own is handled by calling the function by hand with `gcloud` for that date, not through Pub/Sub.
This works for any past date that has no export.

Since a regenerated export can be missing rows, regenerating a date that already has an export would replace a complete original with a less complete file, and the record of what was published that day would be lost.
A manual run should therefore refuse to replace an existing `export.zip`.
The one exception is a second promotion on the same day, whose export replaces that day's export as described above.
Regenerating soon after a failure also helps, since fewer rows will have changed again by then.

### Bucket

The existing `ppdb-<env>-export` bucket is renamed to `ppdb-<env>-public-export` in `gcs.tf` in `idf_deploy`.
The bucket is empty in every environment, so the rename loses nothing.
The `export_public_diff` function's service account is granted `roles/storage.objectAdmin` on the bucket.
There are no read grants for now, since they come with the download service.
There is also no lifecycle rule, because consumers need the full export and every diff after it.

### Implementation sketch

The following sketch shows the export for one day.
It hasn't been run yet.
It works in these steps:

1. Open a streaming upload to `<YYYY-MM-DD>/export.zip` in the bucket. If anything fails, the upload is abandoned and no object is created.
2. Open a ZIP writer in stored mode on top of the upload, so the Parquet files go into the ZIP without being compressed again.
3. For each table, run a query that selects the rows whose `_created_at` or `_updated_at` falls on the export date.
4. Stream the query results as Arrow record batches through the BigQuery Storage Read API, and write them with `pyarrow.parquet.ParquetWriter` into a new member of the ZIP. A table with no rows gets an empty Parquet file with its schema.
5. While each Parquet file is written, compute its SHA-256 checksum and size, and record them in the manifest with its name, table and row count.
6. Write `manifest.json` as the last member of the ZIP.
7. Close the ZIP and the upload, and `export.zip` appears in the bucket.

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

## Open questions

### Download service coordination

The download service's requirements for the folder name and the single ZIP download are described in the problem statement above.
The ZIP file's name (`export.zip` above) is still open.

### Object versioning

Whether to turn on object versioning on the bucket hasn't been decided.
It would keep a copy of any `export.zip` that gets replaced, so an original export could still be recovered after a regeneration.

### SSO tables

Whether the SSO tables should be exported, for example when they're reloaded, still needs to be clarified.

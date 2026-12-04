# Daily exports of the Prompt Products Database

```{abstract}
This note describes how the Prompt Products Database (PPDB) will provide its data for bulk download, through a daily export of new and updated records.
After the production database is rebuilt, the first daily export holds all existing data.
Users will download the exports through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
```

(system-overview)=
## System overview

The PPDB is hosted in Google [BigQuery](https://cloud.google.com/bigquery).
Data is copied from the Alert Production Database (APDB) to the PPDB in replica chunks, each holding the data written to the APDB during a time window, typically about 10 minutes.

Each chunk goes through the following processing:

- **Write:** The chunk is read from the APDB at USDF and written to Parquet files.
- **Upload:** The Parquet files are uploaded to Google Cloud Storage (GCS).
- **Staging:** The chunk's Parquet files are read from GCS and loaded into staging tables in BigQuery. Staged data is not visible to users and has not been appended to the production data tables.
- **Promotion:** Once a day, promotion merges the eligible staged chunks into the production data tables. Promotion is ordered, so the eligible chunks are the first contiguous run of staged chunks after the last promoted one. Promotion then publishes a message to the `promotion-succeeded` Pub/Sub topic to notify downstream processes that depend on it.

The production data tables are in the `ppdb_internal` dataset, and are referred to below as the internal tables.
The public tables are in the `ppdb_public` dataset.
The public `DiaObject` is a separate table, rebuilt from the internal `DiaObject` table on each promotion.
The other public tables are views of the internal tables.
The TAP service queries these views, and the columns it makes accessible to users are determined by `TAP_SCHEMA`.

The internal tables that hold the DIA data are:

- `DiaObject`
- `DiaSource`
- `DiaForcedSource`

Promotion changes the internal DIA tables by:

1. Inserting new rows.
2. Filling in `validityEndMjdTai` on the previous version of a DiaObject when a new version arrives.
3. Merging the [update records](https://github.com/lsst/dax_apdb/blob/main/python/lsst/dax/apdb/apdbUpdateRecord.py) from the APDB into existing rows.

The internal `DiaObject` table keeps every version of each object, and the current version has a NULL `validityEndMjdTai`.
The public `DiaObject` table holds only these current versions.

## Problem statement

Users and other consumers of the PPDB need a way to get its data in bulk, outside of TAP queries.
They need to be able to reconstruct a complete copy of the database and keep it up to date as new data is published, and to retrieve the records published on a given date or range of dates.

### Download service requirements

The exports will be downloaded through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
The following requirements come from DMTN-353 and related discussions.

1. The download service should be able to build an export's path from its date.
2. The date should use the ISO format with dashes, `YYYY-MM-DD`, and should be in UTC.
3. Users should be able to download each export as a single file.
4. ZIP is the preferred archive format, since it is widely supported and a client, such as the download service itself, can retrieve a single table's Parquet file without downloading the whole archive.

### Limitations of the current system

The way data is currently replicated into the PPDB, and the way its tables are structured, have these limitations for a daily export:

1. The PPDB does not record when a row was promoted or last updated. Updates do not change any of the existing timestamp columns.
2. The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it. Promotion can come days after processing, because of replication lag, a chunk that fails to stage, or a stuck chunk holding back later ones. Because of this, it would be difficult to associate the data published on a given day with a range of these timestamps.
3. [BigQuery change history](https://cloud.google.com/bigquery/docs/change-history) only keeps changes for the 7-day time travel window. An export relying only on this feature would be impossible to regenerate after that, for example if an export file were lost or corrupted. The feature would also have to be turned on for every exported table, and promotion currently loses a table's change history when it swaps in a replacement table. [DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) will remove the table swaps, but the 7-day limit would remain.
4. The PPDB keeps no record of the day on which each existing row was promoted, so exports can't easily be generated for the days on which the existing data was actually published (see [Backfilled daily exports](#backfilled-daily-exports)).

Together, these mean the PPDB can't reliably tell which rows were published or changed on a given day.
A daily export needs that information, recorded with each row when it is published.

## Proposed solution

This section describes the proposed design, which has not been implemented yet.
Promotion will mark every row it inserts or updates in the internal DIA tables with new creation and update timestamp columns.
After each promotion, a Cloud Run function selects that day's new and updated rows by those columns and writes them to GCS as one ZIP file, holding a Parquet file per table and a manifest.

The production database will be rebuilt completely with the new columns.
The first promotion on the rebuilt database inserts all existing data, and its export is a normal daily export that holds all of it.
There is no separate full export made by a one-off script.
Consumers who wish to reconstruct the complete dataset apply every daily export in date order, starting with the first.
Resetting to a new full export on some later date is not considered for now, and would become infeasible as the data volume grows.
As of December 2026, no table is over 10 GB, so the first export should be under 30 GB.

### Scope

The export covers the internal DIA tables.
The SSO tables are not exported (see [SSO tables](#sso-tables)), and neither are deleted records.
The APDB has no way to replicate deletes to the PPDB, and promotion doesn't delete rows from the internal DIA tables.
The export therefore only writes new and updated rows.

### What a daily export represents

A daily export holds the data published on a given day: the rows that day's promotion created or updated.
It is a way to keep a copy of the PPDB up to date, not a scientific grouping of the data.
The date is the UTC date of the promotion start time, and it doesn't necessarily correspond to an observing night or any other astronomical concept.
A day's export can hold rows from observations made days earlier, and updated rows from much earlier.
Users who need data from a given night can query the TAP service by visit or the MJD TAI timestamps instead.

As of December 2026, promotion is scheduled at 22:30 UTC, which is early evening in Chile, before observing starts.
Therefore, each night's data is normally included in the next day's export.
If the exports were instead grouped by observation time in UTC, each night's data would be split between two exports, since UTC midnight falls during the Chilean night.

### Timestamp columns

The `TIMESTAMP` columns `_created_at` and `_updated_at` are added to each internal DIA table.
They are referred to below as the creation timestamp and the update timestamp.
The columns are not shown in the `ppdb_public` views or the public `DiaObject` table.
Unlike BigQuery change history, the timestamps are kept as long as the row exists, so a particular day's export can still be made later, for example after a failure.
Though an export made on a later date may be missing some rows, as described in [Late exports](#late-exports).

Promotion records its start time in UTC and passes it as a query parameter to every statement that writes rows.
Every row from one promotion therefore gets the same timestamp value.
Microsecond precision is proposed, but any precision would work.
Since promotion runs once a day and promotions never overlap, seconds would likely be enough.
An insert sets both `_created_at` and `_updated_at`, while an update sets only `_updated_at`.

The update timestamp alone would be enough to select each day's rows.
The creation timestamp records when each row was first published.
The export also adds a `_change_type` column, derived from the creation timestamp, which marks each row as an insert or an update.
A row is an insert if its creation timestamp falls on the export date, and an update otherwise.
Consumers that upsert rows by primary key don't need it.
Consumers that only append data can add the inserts directly, and only need to match the updates against existing rows.

A row can be inserted and then updated by the same promotion, for example a DiaObject version that is closed by a newer version from a later chunk.
Both writes get the same timestamp, so the export holds the row once, with its final values, and marks it as an insert.
This is correct for consumers, since it will be the first time they see the row.

The export selects each day's rows and sets `_change_type` with a query such as:

```sql
SELECT
  *,
  -- A row created on the export date is an insert, and any other row is an
  -- update.
  CASE
    WHEN DATE(_created_at) = @export_date THEN 'insert'
    ELSE 'update'
  END AS _change_type
FROM `ppdb_internal.DiaSource`
-- Rows created on the export date, even if updated again on a later day.
WHERE DATE(_created_at) = @export_date
-- Rows inserted or updated on the export date and not changed since.
   OR DATE(_updated_at) = @export_date
```

Every statement that changes rows must set the update timestamp, or the change will never reach an export.
Today these are the changes promotion makes, listed in [System overview](#system-overview).
The same applies to any change made outside promotion, such as a data correction run by hand, or the affected rows will not be exported.
[DM-57259](https://rubinobs.atlassian.net/browse/DM-57259), which changes promotion to write the internal tables in a single transaction, is likely to be implemented first.
It is not strictly required, but it would simplify the export, since the timestamp columns would not have to be carried over through table swaps and copies.

(columns-and-diaobject-versions)=
### Columns and DiaObject versions

Each table is exported with the columns available to users in TAP, as described in `TAP_SCHEMA`, plus `_created_at`, `_updated_at` and `_change_type`.
The export reads from the internal tables rather than the `ppdb_public` views.

`DiaObject` is a special case, and how it is exported is not fully decided.
The proposal is to export it from the complete internal table, with every version and with `validityEndMjdTai`, which is not available in TAP.
A version closed by a promotion then appears in that promotion's export as an updated row, next to the new version.
If only the current versions were exported, as the public table holds, the changes could be difficult to process downstream.

(running-the-export)=
### Running the export

The export is a Cloud Run function triggered by Pub/Sub, and can be moved to a Cloud Run job later if exports ever take too long for a function.
A failed export doesn't affect promotion, since the export is a downstream process.
The export shouldn't normally be run by hand, except to recover from a failure, as described in [Failures](#failures).

After a successful promotion, the export receives the promotion's message through its own subscription.
The message currently includes the time the promotion finished, to the second, and [DM-57260](https://rubinobs.atlassian.net/browse/DM-57260) plans to change it to the commit time of the promotion's transaction.
Neither time matches the creation and update timestamps, which promotion has to set before it commits.
The message should therefore also carry the timestamp value that promotion wrote to the rows, and the export should select rows by that value.
The times normally fall on the same UTC date, but could differ if a promotion runs across midnight UTC.

Currently, if no chunks were promoted, no message is sent and no export runs.
This may change so that a message is sent when no chunks were promoted, since a promotion with no new data is still a success.
The export would then write an empty export for that date (see [Empty exports](#empty-exports)).

Each export covers one UTC date, the date of the promotion start time, and selects every row whose creation or update timestamp falls on that date.
The design assumes that promotion succeeds at most once per UTC date, so each date has at most one export.
The current system does not enforce this.
Promotion is scheduled once a day, but nothing prevents a second promotion on the same date, for example one run by hand.
Promotion would need to be changed to refuse to run on a date that already has a successful promotion.
A promotion that fails publishes no message, so it can be run again the same day without producing a second export.

(late-exports)=
### Late exports

An export made after its date may be missing some rows.
This happens when a failed export is made later, or when an export file is lost or corrupted and has to be regenerated.
Each row keeps only the time of its latest change, so a row updated on one day and again on a later day no longer matches the earlier day.
A late export of the earlier day would leave that row out, unless the row was created that day.
Every row it does include has its current values.
Consumers still end up with the correct data, since the row is in the later day's export with its latest values.
Making the export soon after a failure keeps this small, since fewer rows will have changed again by then.
Because a regenerated export can be missing rows that the original has, a date that already has an export is only exported again to replace a file that is lost or corrupted.

### File structure

Each export is a single ZIP file in the export bucket, at `<YYYY-MM-DD>/export.zip`.
The folder is named for the UTC date of the promotion start time.
The file name is not final, as described in [Download service coordination](#download-service-coordination).

```
<export bucket>/
  2026-12-02/
    export.zip
      DiaObject.parquet
      DiaSource.parquet
      DiaForcedSource.parquet
      manifest.json
```

Consumers don't see the folders.
They request exports by date or date range through the download service.
The files are kept permanently in GCS, because consumers need every daily export in order to fully reconstruct the complete dataset.

The data for one table has a single Parquet file, with the columns described in [Columns and DiaObject versions](#columns-and-diaobject-versions).
Every export has a Parquet file for each of the tables, even when a table has no rows that day.
The Parquet compression codec is configurable, with Snappy as the default for the widest compatibility with readers.
The Parquet files are stored in the ZIP without further compression, since they are already compressed.
This also lets a client read a single table's file from the ZIP without downloading the whole archive.

### Manifest

Each export includes a manifest, `manifest.json`, as the last file in the ZIP.
It describes the export as a whole: the date it covers, the schema version, the promotion that produced it, and each Parquet file with its row count, size and checksum.
Consumers can use it to check that an export is complete and intact, and to tell when the schema changes, without opening the Parquet files.
For example:

```json
{
  "manifest_version": 1,
  "date": "2026-12-02",
  "schema_version": "9.0.0",
  "promotion_time": "2026-12-02T22:30:00.418263+00:00",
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

- `manifest_version` is the version of the manifest's own layout, so consumers can tell when its fields change.
- `date` is the UTC date the export covers.
- `schema_version` is the PPDB schema version from `sdm_schemas`, so consumers know when the columns change.
- `promotion_time` is the start time of the promotion that produced the export.
- `exported_at` is when the export was written.

The `files` list has one entry per Parquet file in the ZIP, with its name, table, row count, size in bytes and SHA-256 checksum.
The checksum applies to that file alone.
Column lists are left out, since each Parquet file has a self-descriptive schema, which readers use in a schema-on-read approach.
The manifest could also link to a permanent URL of the PPDB schema YAML in `sdm_schemas` for that version.
It would be redundant with `schema_version`, but convenient, if such a link can be produced reliably.

(failures)=
### Failures

How each kind of export error is handled is not decided in detail.
An error that can't be recovered from is logged, and the message is acknowledged so it is not delivered again.
Some transient errors might be retried or recovered from within the function.
Pub/Sub delivers a message again after a crash or a timeout, and after too many attempts, the message goes to a dead-letter topic.
A message that arrives again for a date that already has an export does nothing.
A failure that doesn't clear on its own could be handled by calling the function by hand with `gcloud` for that date.

### Implementation approach

This section is technical and preliminary.
It describes one idea for producing a single Parquet file per table, and does not affect the download service or require any decision or commitment from stakeholders.
A typical approach would use the BigQuery `EXPORT DATA` statement to write each table's query results to GCS.
`EXPORT DATA` writes a varying number of files per table, though, depending on the size of the results.
Producing one Parquet file per table would then mean concatenating each table's files.
The function would also have to wait for the results of every DIA table to finish, which would complicate it and probably make it run longer.

An alternative, and probably the approach that will be used, is to stream each table's query results straight into the ZIP, and stream the ZIP to GCS as it is written.
The export can be written in Python with the Google Cloud client libraries, `pyarrow` and the standard `zipfile` module.
Memory use stays small whatever the size of the tables.

The export works in these steps:

1. Open a streaming upload to `<YYYY-MM-DD>/export.zip` in the bucket. If anything fails, the upload is abandoned and no object is created.
2. Open a ZIP writer in stored mode on top of the upload.
3. For each table, run a query that selects the rows whose creation or update timestamp falls on the export date, and adds the `_change_type` column.
4. Stream the query results as Arrow record batches through the BigQuery Storage Read API, and write them with `pyarrow.parquet.ParquetWriter` into a new member of the ZIP.
5. While each Parquet file is written, compute its SHA-256 checksum and size, and record them in the manifest with its name, table and row count.
6. Write `manifest.json` as the last member of the ZIP.
7. Close the ZIP and the upload. Only then does `export.zip` appear in the bucket.

The core of the export nests these writers:

```python
with (
    blob.open("wb", content_type="application/zip") as gcs_file,
    zipfile.ZipFile(gcs_file, "w", compression=zipfile.ZIP_STORED) as zip_file,
):
    for table in TABLES:
        rows = bq_client.query(sql[table], job_config=job_config).result()
        with zip_file.open(f"{table}.parquet", "w", force_zip64=True) as member:
            writer = None
            for batch in rows.to_arrow_iterable(bqstorage_client=read_client):
                if writer is None:
                    writer = pq.ParquetWriter(member, batch.schema)
                writer.write_batch(batch)
            writer.close()
    zip_file.writestr("manifest.json", json.dumps(manifest))
```

This approach produces exactly one Parquet file per table in a single pass, without intermediate files in GCS or a separate step to combine them.
A partial export never becomes visible, since the ZIP only appears in the bucket once it is complete.
It has not been tested yet.

## Open questions

(download-service-coordination)=
### Download service coordination

The ZIP file's name (`export.zip` above) is still open.
A name that includes the date, such as `ppdb-export-<YYYY-MM-DD>.zip`, would keep each downloaded file's name unique, so a user who downloads several exports doesn't end up with many files called `export.zip`.
The download service could also set a unique name when the file is downloaded, for example with a `Content-Disposition` header that includes the date, so the stored name could stay fixed.

(empty-exports)=
### Empty exports

A day with no promoted chunks currently gets no promotion message, so no export runs and the date has no folder.
The assumption is that such a day will get an empty export, with a manifest and a Parquet file with no rows for each table.
Consumers and the download service can then tell a day with no data from a failed export.
The alternative is that the download service reports that there are no files for the selected dates, or skips them when processing a request for several dates.
This needs to be agreed with the download service.

(sso-tables)=
### SSO tables

The SSO tables are assumed never to need exporting.
They are fully regenerated every day, so exporting them would mean exporting the entire tables each time, which would not be feasible.

### Bulk changes

A change that touches most rows, such as a schema migration that fills in a new column, would set the update timestamp on all of those rows.
The next daily export would then by default hold most of the database.
This could work at the current data volume, but it will not scale.
How to handle this has not been decided.

(backfilled-daily-exports)=
### Backfilled daily exports

With the rebuild, all existing data is promoted on one day and lands in the first daily export.
Backfilled daily exports would instead divide the existing data by the days on which it was originally promoted.
It has not been decided whether these are needed.

The internal tables keep no record of when each existing row was originally promoted, so the rows would have to be dated from another source.
The existing MJD TAI timestamp columns, or the `visit` column, which encodes the observing day, could be used.
Each row would go into the export for the day after its observing day, which matches the normal promotion schedule.
But these columns record when data was observed, not when it was published, so rows that were promoted late would land on a different day.
Changes from APDB update records could not be dated this way.

A closer match could come from the chunk tracking database, which records when each chunk was promoted.
The rebuild could promote the chunks grouped by their original promotion date, setting the timestamps to the original promotion times, and the exports for those dates could then be generated afterwards.
Each chunk's `updates.parquet` file would also date the changes from APDB update records.
These exports would still be made after their dates, so they would have the same limits as other [late exports](#late-exports).

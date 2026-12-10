# Daily exports of the Prompt Products Database

```{abstract}
Users of the Prompt Products Database (PPDB) may want to download its data in bulk and keep their own copy up to date, for example to load it into a data lake or for offline analysis in a Python environment.
The proposed design for daily exports of the PPDB writes out, once a day, the records created or updated since the previous export.
New timestamp columns in the DIA tables record when promotion created or last updated each row.
An export runs on a fixed schedule, independent of promotion, and selects rows by these timestamps from a high watermark left by the previous export.
Each export is a single ZIP file, with one or more Parquet files per table and a manifest.
Users will download the exports by date through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
Applied in date order, the daily exports can reconstruct the complete dataset, as long as every export since the first is available.
```

(system-overview)=
## System overview

The PPDB is hosted in Google [BigQuery](https://cloud.google.com/bigquery), and is meant to faithfully represent the contents of the Alert Production Database (APDB) and the alert stream.
Data is replicated from the APDB to the PPDB in replica chunks, each holding what was written to the APDB during a short time window, typically about 10 minutes.
Each chunk has an increasing ID that encodes the time when the chunk was generated.
The ID uniquely identifies the chunk and gives its order as emitted by the APDB.
Each chunk also carries its own timestamp metadata, so the ID is not needed to tell when the chunk was written.
Each chunk goes through the following processing:

- **Write:** The chunk is read from the APDB at USDF and written to Parquet files.
- **Upload:** The Parquet files are uploaded to Google Cloud Storage (GCS).
- **Staging:** The files are loaded into staging tables in BigQuery. Staged data is not visible to users and is not yet part of the production tables.
- **Promotion:** Promotion merges the eligible staged chunks into the production tables. It currently runs once a day, but may run more often in the future. Promotion is ordered, so the eligible chunks are the first contiguous run of staged chunks after the last promoted one. When it finishes, promotion publishes a Pub/Sub message to notify downstream processes.

The production tables are in the `ppdb_internal` dataset and are called the internal tables below.
Users see the public tables in the `ppdb_public` dataset through TAP, which exposes the columns listed in `TAP_SCHEMA`.
Most public tables are views of the internal tables, but the public `DiaObject` is a separate table that promotion rebuilds each time.

The DIA catalogs are held in these internal tables:

- `DiaObject`
- `DiaSource`
- `DiaForcedSource`

Promotion changes these tables by:

1. Inserting new rows from all of the eligible staged chunks.
2. Filling in `validityEndMjdTai` on the previous version of a DiaObject when a new version arrives.
3. Merging the [update records](https://github.com/lsst/dax_apdb/blob/main/python/lsst/dax/apdb/apdbUpdateRecord.py) from the APDB into existing rows.

The internal `DiaObject` table keeps every version of each object, and marks the current one with a NULL `validityEndMjdTai`.
The public `DiaObject` table holds only these current versions.

## Problem statement

Users of the PPDB may want to get its data in bulk, outside of TAP queries, for example to load it into their own systems such as a data lake, or for offline analysis in a Python environment.
They may want a complete, up-to-date copy of the database, or only the records published on certain dates.

### Use cases

Two broad use cases have been identified:

1. **Replication:** Users keep their own complete copy of the PPDB, such as a data lake, up to date by applying each export in turn.
2. **Recent data:** Users want the previous night's new data as Parquet files, for example to look at it, without querying the database.

Many users are expected to fall in the second group.
The design targets replication, which requires every inserted and updated row.
An export is therefore a superset of the data that the second use case wants, and its rows can be filtered by their observation times.

### Download service requirements

The exports will be downloaded through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
That technote sets these requirements, some of which emerged from related discussions:

1. The download service should be able to build an export's complete path in cloud storage from its date.
2. The date should be a UTC date in ISO format with dashes, `YYYY-MM-DD`.
3. Users should be able to download each export as a single file.
4. ZIP is the preferred archive format. It is widely supported, and a client, such as the download service itself, can retrieve a single table's files without downloading the whole archive.

(limitations-of-the-current-system)=
### Limitations of the current system

The PPDB's current replication process and table structure have these limitations for a daily export:

1. The PPDB does not record when a row was promoted or last updated. Updates do not change any of the existing timestamp columns.
2. The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it. Promotion can come days after processing, because of replication lag, a chunk that fails to stage, or a stuck chunk holding back later ones. It would therefore be difficult to tie the data published in a given period to a range of these timestamps.
3. [BigQuery change history](https://cloud.google.com/bigquery/docs/change-history) only keeps changes for the 7-day time travel window, so an export built on it would be impossible to regenerate after that, for example if the export file were lost or corrupted. It would also have to be turned on for every exported table, and promotion currently loses a table's change history when it swaps in a replacement table. [DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) will remove the table swaps, but the 7-day limit would remain.

In short, the PPDB cannot reliably tell which rows were published or changed since a given time.
A daily export requires that information, recorded with each row as it is published.

## Proposed solution

An initial implementation of the design is in progress in [DM-56958](https://rubinobs.atlassian.net/browse/DM-56958).
Promotion will mark every row it inserts or updates in the internal DIA tables with new creation and update timestamps.
Once a day, at a fixed time, a Cloud Run job selects the rows created or updated since the previous export by these timestamps.
It writes them to GCS as one ZIP file holding one or more Parquet files per table and a manifest.
The export does not depend on when or how often promotion runs.

The production database will be rebuilt from scratch with the new columns.
The first export after the rebuild has no previous export to start from, so it will hold all existing data.
As of December 2026, this first export should still be a manageable size for a single download.
Consumers who wish to reconstruct the complete dataset apply every daily export in date order, starting with the first.
Existing data is not divided into exports by the days on which it was originally promoted.
After the first export, each export holds only the data published since the previous one.
Complete copies of the PPDB made at later dates are outside the scope of this design (see [Retention and complete copies](#retention-and-complete-copies)).

### What a daily export represents

The export covers the internal DIA tables.
It does not cover the SSO tables (see [SSO tables](#sso-tables)) or deleted records.
The APDB currently has no way to replicate deletes to the PPDB, and promotion never deletes rows from the internal DIA tables, so the export only ever writes new and updated rows.

A daily export holds every row that promotion created or updated in the PPDB since the previous export, whether by one promotion or several.
Since it holds all of the data back to the previous export, it is typically, but not always, one day's worth of data.
It may include more, for example after a failed export, whose rows are carried into the next one.
Its date is a UTC date, and the export normally holds the data inserted or updated in the PPDB on that date, so each UTC date corresponds to at most one export.
This is the choice for now, and review of this design may refine it.
The date does not represent an observing night, a `day_obs`, or any other astronomical concept, and the exports make no attempt to group the data by any other means.
Users must be informed of this, for example in the documentation of the download service, since many will expect otherwise.
Astronomers may read a date as a `day_obs`, but the export for a date typically holds the night whose `day_obs` is the day before (see [Running the export](#running-the-export)).
An export can also hold rows from observations made days earlier, and updated rows from much earlier.
Users who want the data from a given night can filter an export's rows by their MJD TAI timestamps, or query the TAP service by visit.
An export holds the current values of each row it includes, not every change made to it.
Values that a row held only briefly, such as before a second update between two exports, never appear in an export, just as they are no longer visible through TAP.

(accuracy-of-replicated-copies)=
### Accuracy of replicated copies

A user's copy of the PPDB is only as accurate as the exports applied to it, and the way they were applied.
A copy can become incomplete or inaccurate in several ways, for example when an export is skipped or applied twice, when updates are applied without the full primary key, when a schema change is handled incorrectly downstream, or when a regenerated export is missing rows.
Such a copy no longer matches the PPDB, and the discrepancies could affect scientific results derived from it.
Experience with other incremental replication protocols suggests that a copy built from many incremental exports will eventually drift from its source, whatever the cause.
The manifest's row counts and checksums help detect some of these problems, but not all of them.
Where feasible, results derived from a replicated copy should ideally be confirmed by queries against the live PPDB through TAP.

(timestamp-columns)=
### Timestamp columns

Each internal DIA table gets two `TIMESTAMP` columns, `_created_at` and `_updated_at`, called the creation timestamp and the update timestamp below.
They are not shown in the public tables.
Unlike BigQuery change history, they are kept for as long as the row exists, so an export can still be regenerated later, though a regenerated export may be missing some rows (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

Promotion records its start time in UTC and passes it as a query parameter to every statement that writes rows, so every row from one promotion gets the same timestamp value.
An insert sets both `_created_at` and `_updated_at`, while an update sets only `_updated_at`.
A precision of seconds is enough, since promotions run one at a time and start far more than a second apart.
The timestamps only tell when a set of rows was published, and are never used to compare individual rows, so finer precision such as microseconds is unneeded.

Since an insert also sets the update timestamp, the update timestamp alone is enough to select an export's rows.
The creation timestamp records when each row was first published, and lets the export add an `_operation_type` column with the value `insert` or `update`.
A row is an insert if it was created within the export's window, and an update otherwise.
This is redundant with the timestamps, but saves consumers from working it out.
The more natural name `_change_type` is reserved in BigQuery, which rejects column names starting with `_CHANGE_TYPE` in any case, so `_operation_type` was chosen instead.
Consumers that upsert rows by primary key do not need `_operation_type`, but consumers that only append data can add the inserts directly and only match the updates against existing rows.
Upserts must use the full primary key from the PPDB schema.
For `DiaObject`, this is `diaObjectId` together with `validityStartMjdTai`, and upserting on `diaObjectId` alone would collapse an object's versions into one row.

A row can be inserted and then updated within the same window, either by one promotion or by two.
An example is a DiaObject version that is closed by a newer version from a later chunk.
The export holds the row once, with its final values, as an insert.
That is correct for consumers, since it will be the first time they see the row.
Within a single promotion, this relies on promotion applying an update after the insert it changes.
It does, since chunks are promoted in ID order, and an update record always comes from a later chunk than the row it changes.

The export selects its rows and sets `_operation_type` with a query such as:

```sql
SELECT
  *,
  -- A row created within the window is an insert, and any other row is an
  -- update.
  CASE
    WHEN _created_at >= @window_start THEN 'insert'
    ELSE 'update'
  END AS _operation_type
FROM `ppdb_internal.DiaSource`
-- Rows inserted or updated within the window and not changed since.
WHERE _updated_at >= @window_start
  AND _updated_at < @window_end
```

Every statement that changes rows must set the update timestamp, or the change will never reach an export.
These are the promotion steps listed in the [System overview](#system-overview).
Changes made outside promotion, such as data corrections run by hand, are not expected or supported, and the design makes no provision for them.

[DM-57259](https://rubinobs.atlassian.net/browse/DM-57259), which changes promotion to write the internal tables in a single transaction, is likely to be implemented first.
Although not strictly required, it would simplify the export, since the timestamp columns would not have to be carried through table swaps and copies.

(columns-and-diaobject-versions)=
### Columns and DiaObject versions

Each table is exported with the columns available to users in TAP, as listed in `TAP_SCHEMA`, plus `_created_at`, `_updated_at` and `_operation_type`.
The export reads from the internal tables rather than the public ones.

`DiaObject` is exported with its full history, from the complete internal table, with every version and with `validityEndMjdTai`, which TAP does not show.
A version closed by a promotion then appears in the next export as an updated row, next to the new version.
If only the current versions were exported, as the public table holds them, the changes could be difficult to process downstream.
A new version has a new primary key, since its `validityStartMjdTai` differs, so a consumer upserting by primary key would add it as a new row and keep the old version too.
Without `validityEndMjdTai`, nothing in the export would say that the old version had been closed.
The consumer would have to find and replace older versions by `diaObjectId` itself, and would lose the object's history.

(running-the-export)=
### Running the export

The export is a Cloud Run job, since some exports, such as the first one, may take longer than a Cloud Run function allows.
Cloud Scheduler starts the job at 00:00 UTC every day.
The job labels its export with the previous UTC date, so the export that runs at 00:00 UTC on 2026-12-03 is the export for `2026-12-02`.
As of December 2026, promotion is scheduled once a day at 22:30 UTC, which leaves a window of an hour and a half between promotion and the export for the promotion to finish.
With one promotion a day, each export then holds all of the data from that day's promotion.
The export can also handle any number of promotion runs a day, since it holds whatever all of them published since the previous export.
Promotion runs in the early evening in Chile, before observing starts, so each night's data is promoted on the UTC date on which the night ended.
The data from the night whose `day_obs` is 2026-12-01 is then normally in the export for `2026-12-02`.

The export does not depend on promotion, and does not wait for a message from it.
A failed export does not affect promotion.
The export should not be run by hand, except to regenerate an export whose file was lost, corrupted or wrong (see [Failures](#failures)).

For each internal DIA table, the job runs a query that selects the rows in its window and adds the `_operation_type` column, and writes the results as one or more Parquet files.
It then packages the files for all of the tables, with a manifest, into a single ZIP file in the export bucket.
The ZIP file only appears in the bucket once it is complete, so the download service never sees a partial export.
The layout of the ZIP file and its manifest are described in [File structure](#file-structure) and [Manifest](#manifest), and how they are produced in [Technical implementation](#technical-implementation).

(export-window-and-watermark)=
### Export window and watermark

Each export covers a window of update timestamps, from its start, inclusive, to its end, exclusive.
The start of the window is a high watermark: the end of the previous successful export's window.
The end of the window is the time at which the export starts.
Consecutive windows therefore meet without gaps or overlaps, and every row created or updated after the first export lands in exactly one later export.

For now, the watermark is kept in a small JSON file in the export bucket.
The file records the date and window of each successful export, and the latest window's end is the watermark.
The export updates the file only after its ZIP file has been written.
An export that fails leaves the watermark unchanged, so the next export starts its window where the failed one would have started.

A promotion that is still running when an export starts would break this.
Its rows carry its start time, which may fall before the end of the export's window, but the export cannot see them until the promotion commits.
If the export ignored this, it would move the watermark past those rows, and no later export would include them.
The export should therefore end its window at the start time of any promotion still in progress, so that promotion's rows fall into the next window instead.
This requires a record of promotion runs, which the PPDB does not keep today.
[DM-57260](https://rubinobs.atlassian.net/browse/DM-57260) adds a promotion log to the chunk tracking database, which the export could check.
A promotion that crashes or times out may leave its record marked as still running.
The export should treat such a record as a failed run once it is older than the promotion's timeout, so that it does not hold back every later export.
With promotion scheduled 90 minutes before the export, the overlap should be rare.

The download service builds an export's path from its date, so each date has at most one export.
A date gets no export when its scheduled export fails, or when no rows were created or updated in its window.
In both cases the next export picks up the rows, so consumers do not miss any data.
When the window holds no rows, the export writes no ZIP file, but still records the window and moves the watermark.
Users should not have to probe for exports by date, since an error response, such as HTTP 404, could also have other causes.
The download service should therefore provide a way to list the available exports, with each one's date and window, so that users can tell which dates have no export.

(missed-and-regenerated-exports)=
### Missed and regenerated exports

Under normal operating conditions, each export runs on schedule, and no export is missed or has to be made again.

A scheduled export can be missed in several ways:

- The export fails, and its retries fail too.
- The Cloud Run job or its schedule is down or disabled.
- The PPDB is taking downtime, with all of its services turned off.

The date of a missed export gets no export.
The next scheduled export starts from the unchanged watermark, so it includes the rows that the missed export would have held.
A missed export is not run again by hand, since the next export already includes its rows.

An export may also have to be regenerated after it was written:

- The export file was lost or corrupted in storage.
- The export file was wrong or incomplete, for example because of a bug in the export.

A regenerated export uses the window recorded for its date, but may be missing some rows.
Each row keeps only the time of its latest change, so a row updated in one window and again in a later one no longer falls in the earlier window.
A regenerated export of the earlier window leaves that row out, unless the row was created in that window.
Every row a regenerated export does include has its current values.
Consumers still end up with the correct data, since the row is in a later export with its latest values.
Regenerating an export as soon as possible keeps the number of missing rows small, since fewer rows will have been updated again by then.

Because a regenerated export could be missing rows which were originally present, a date that already has an export is only exported again to replace a file that is lost, corrupted or wrong.
Only a granular change log, recording every update with the time of the promotion that made it, would allow a regenerated export to include exactly the original rows.
Inserts do not need to be logged, since the creation timestamp never changes.
The rows would still have their current values, unless the log also recorded the values written by each update.

(handling-bulk-changes)=
### Handling bulk changes

A change such as a schema migration that fills in a new column could potentially touch most or all of the rows in a table.
If the update timestamp were set on those rows, the next daily export would contain most of the database.
This could work at the current data volume, but it will not scale.
Leaving the timestamp unchanged causes a different problem.
The new values would not appear in a daily export until the rows were changed in promotion, so consumers would miss the change, and their copies of the data would diverge from the PPDB.
Bulk changes may therefore require some way to deliver them to consumers that does not rely on the daily exports alone.

The APDB fills in default values for new columns that cannot be NULL, and the PPDB does not backfill existing rows.
Rows replicated after the schema migration would therefore carry the default value, while existing rows would be left with NULL.
To avoid this mix, the schema migration in the PPDB should add the new column and fill in the same default value on the existing rows with a DML statement in BigQuery.
This statement should not change `_updated_at`, so the rows it fills in do not appear in the next daily export.
Rows that the APDB replicates after its own migration carry the same default value, which harmlessly repeats the one already in the PPDB.
The new column appears in the daily exports from the next export onward, and the `schema_version` in the manifest marks the change.
Since the default value is part of the schema, consumers can fill it in on their own existing rows, and their copies stay consistent with the PPDB.

(file-structure)=
### File structure

The exports are stored in a GCS bucket that will be called `ppdb-prod-public-exports` in production.
Each type of export has its own folder in the bucket, and the daily exports described here are in `daily`.
Other types of exported data may eventually be kept in the same bucket.

Each daily export is a single ZIP file, `daily/ppdb-export-<YYYY-MM-DD>.zip`, named for the export's date.
The folder is flat, with no folder for each date, so the download service can build the path directly from the date.
The date in the name also keeps the name of each downloaded file unique, so a user who downloads several exports does not end up with many files of the same name.

```
ppdb-prod-public-exports/
  daily/
    ppdb-export-2026-12-02.zip
      DiaObject-part-000000.parquet
      DiaSource-part-000000.parquet
      DiaForcedSource-part-000000.parquet
      DiaForcedSource-part-000001.parquet
      manifest.json
    ppdb-export-2026-12-03.zip
      ...
```

How long the exports are kept in GCS is not decided (see [Retention and complete copies](#retention-and-complete-copies)).

The data for each table is in one or more Parquet files, with the columns described in [Columns and DiaObject versions](#columns-and-diaobject-versions).
The files are named `<table_name>-part-<sequence>.parquet`, where the sequence is a six-digit, zero-padded number starting from `000000`.
A small table usually has a single file, but a large one may be split into several.
Common Parquet readers, such as `pyarrow`, `pandas`, Spark and DuckDB, can read a table's files together as one table.
Every export has at least one Parquet file for each of the tables, even when a table has no rows in the export's window.
Consumers can then read every export the same way, without first checking which tables are present.
A file with no rows still carries the table's schema, and a missing file always means that the export is incomplete.
The Parquet compression codec is configurable, with Snappy as the default for the widest compatibility with readers.
The Parquet files are stored in the ZIP without further compression, since they are already compressed.

(manifest)=
### Manifest

Each export includes a manifest, `manifest.json`, as the last file in the ZIP.
It describes the export as a whole: its date, its window, the schema version, and each Parquet file with its row count, size and checksum.
Consumers can use it to check that an export is complete and intact, and to notice schema changes, without opening the Parquet files.
For example:

```json
{
  "manifest_version": 1,
  "date": "2026-12-02",
  "window_start": "2026-12-02T00:00:04+00:00",
  "window_end": "2026-12-03T00:00:03+00:00",
  "schema_version": "9.0.0",
  "exported_at": "2026-12-03T00:11:37+00:00",
  "files": [
    {
      "name": "DiaObject-part-000000.parquet",
      "table": "DiaObject",
      "row_count": 51234,
      "size_bytes": 18734562,
      "sha256": "3b4f9c..."
    },
    {
      "name": "DiaSource-part-000000.parquet",
      "table": "DiaSource",
      "row_count": 120345,
      "size_bytes": 40211876,
      "sha256": "a91e07..."
    },
    {
      "name": "DiaForcedSource-part-000000.parquet",
      "table": "DiaForcedSource",
      "row_count": 415056,
      "size_bytes": 56454172,
      "sha256": "6c2d55..."
    },
    {
      "name": "DiaForcedSource-part-000001.parquet",
      "table": "DiaForcedSource",
      "row_count": 415056,
      "size_bytes": 56454172,
      "sha256": "e04b18..."
    }
  ]
}
```

- `manifest_version` versions the manifest's own layout, so consumers can tell when its fields change.
- `date` gives the date with which the export is labeled.
- `window_start` and `window_end` bound the update timestamps of the rows in the export, with the start included and the end excluded.
- `schema_version` identifies the PPDB schema version in `sdm_schemas`, so consumers know when the columns change.
- `exported_at` records when the export was written.

The `files` list has one entry per Parquet file, with its name, table, row count, size in bytes and SHA-256 checksum.
Consumers can use the checksum to verify the integrity of each part after extracting it from the ZIP file.
Column lists are left out, since each Parquet file carries a self-descriptive schema that readers use in a schema-on-read approach.

(failures)=
### Failures

The export should recover gracefully from errors where possible.
Transient errors, such as a timeout or a temporary service outage, should be retried a reasonable number of times before the export gives up.
An export that still fails should be clearly logged.
Its rows are not lost, since the next scheduled export picks them up from the unchanged watermark (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

A utility should be provided to regenerate the export for a specific date, when its file was lost, corrupted or wrong.
It uses the window recorded for that date, and does not move the watermark.
An export never overwrites an existing file, so replacing a file that is corrupted or wrong requires deleting it first.

(alternatives-considered)=
### Alternatives considered

Users could instead be given the APDB replica chunks directly, since they already hold everything replicated to the PPDB.
This has several drawbacks:

1. There would be many small files, some holding little data, rather than a few files of consistent size for each table.
2. Consumers would have to repeat the processing that the PPDB applies, such as filling in `validityEndMjdTai` when a DiaObject version is closed.
3. The chunks keep updates apart from inserts, as partial records, so applying them requires every update since the start of the PPDB. The export instead writes complete rows, so a user can start from any export.
4. One file per day is required, so the chunks would still have to be packaged into a ZIP file for each date.

BigQuery change history was also considered, but has the drawbacks described in [Limitations of the current system](#limitations-of-the-current-system).

(technical-implementation)=
### Technical implementation

The export streams each table's query results straight into the ZIP, while also streaming the ZIP to GCS as it is written.
It is written in Python with the Google Cloud client libraries, `pyarrow` and the standard `zipfile` module.

A typical approach would instead use the BigQuery `EXPORT DATA` statement, which writes a query's results to GCS as Parquet files.
Given a URI with a single `*` wildcard, it writes one or more files and fills in the wildcard with a 12-digit sequence number.
For a query with no rows, it still writes a single Parquet file with the query's schema and no rows.
For each table, the export would wrap the query shown in [Timestamp columns](#timestamp-columns):

```sql
EXPORT DATA OPTIONS (
  uri = 'gs://<bucket>/tmp/2026-12-02/DiaSource-part-*.parquet',
  format = 'PARQUET',
  compression = 'SNAPPY',
  overwrite = true
) AS
SELECT ...
```

The job would then copy the files into the ZIP, renaming them to the sequence numbers described in [File structure](#file-structure), and computing each one's checksum and size as it copies it.
`EXPORT DATA` was rejected because of its drawbacks for this export:

1. Every file is written to GCS twice, once by BigQuery and again when it is copied into the ZIP.
2. The temporary files must be cleaned up, including after a failed export.
3. BigQuery decides how many files to write and how large they are, and the export cannot control either. It may write many small files.

The job opens the ZIP on top of a streaming upload to the bucket, writes each table's data into it, and then adds the manifest as the last member:

```python
with export_blob.open(
    "wb", content_type="application/zip", if_generation_match=0
) as gcs_file:
    # The ZIP is closed only on success. On an error, it is left open, so
    # that the upload is abandoned and the original error is raised.
    zip_file = zipfile.ZipFile(gcs_file, "w", compression=zipfile.ZIP_STORED)
    for table in TABLES:
        manifest["files"].extend(
            write_table_data(zip_file, table, file_bytes, row_group_bytes)
        )
    zip_file.writestr("manifest.json", json.dumps(manifest, indent=2))
    zip_file.close()
```

The `if_generation_match=0` condition makes the upload fail if the file already exists, so an export never overwrites one.

For each table, the job runs the query and reads its results as Arrow record batches through the BigQuery Storage Read API.
The table is split into parts by size rather than by row count, since the rows of the tables differ widely in size.
A new part starts once the current one reaches `file_bytes`, 256 MiB by default, so a part can exceed it by up to one row group:

```python
def write_table_data(zip_file, table, file_bytes, row_group_bytes):
    """Write a table's rows in the export window to one or more Parquet files
    in the ZIP, and return their manifest entries.
    """
    rows = bq_client.query(sql[table], job_config=job_config).result()
    batches = rows.to_arrow_iterable(bqstorage_client=read_client, max_stream_count=4)
    entries = []
    part = Part(zip_file, table, schema[table], 0, row_group_bytes)
    try:
        for batch in batches:
            if part.size >= file_bytes:
                entries.append(part.close())
                part = Part(zip_file, table, schema[table], len(entries), row_group_bytes)
            part.write(batch)
    finally:
        # Stops the download thread, which could otherwise keep the job
        # from exiting after an error.
        batches.close()
    entries.append(part.close())
    return entries
```

The first part is opened before any rows are read, so a table with no rows gets a Parquet file with the schema but no rows.
A new part is opened only when there is a batch to write, so no empty part is left at the end.

Each part is a member of the ZIP, written with `pyarrow.parquet.ParquetWriter`.
The Storage Read API returns batches of only a few hundred rows.
Writing each batch as its own row group would leave thousands of row groups in each file, and the writer keeps their metadata in memory until it writes the file's footer.
The part therefore buffers the batches and writes them as one row group once they hold about `row_group_bytes` of Arrow data, 64 MiB by default.
This keeps the memory use flat, and also makes the files faster to read:

```python
class Part:
    """One Parquet file of a table, written as a member of the ZIP."""

    def __init__(self, zip_file, table, schema, sequence, row_group_bytes):
        self.name = f"{table}-part-{sequence:06d}.parquet"
        self.table = table
        self.row_count = 0
        self.row_group_bytes = row_group_bytes
        self.member = zip_file.open(self.name, "w", force_zip64=True)
        self.out = HashingWriter(self.member)
        self.writer = pq.ParquetWriter(self.out, schema, compression="snappy")
        self.buffer = []
        self.buffer_bytes = 0

    @property
    def size(self):
        return self.out.size

    def write(self, batch):
        self.buffer.append(batch)
        self.buffer_bytes += batch.nbytes
        self.row_count += batch.num_rows
        if self.buffer_bytes >= self.row_group_bytes:
            self.flush()

    def flush(self):
        if self.buffer:
            self.writer.write_table(pa.Table.from_batches(self.buffer))
            self.buffer = []
            self.buffer_bytes = 0

    def close(self):
        self.flush()
        self.writer.close()
        self.member.close()
        return {
            "name": self.name,
            "table": self.table,
            "row_count": self.row_count,
            "size_bytes": self.out.size,
            "sha256": self.out.sha256.hexdigest(),
        }
```

A small wrapper around each ZIP member computes the file's checksum and size as the Parquet data passes through it:

```python
class HashingWriter(io.RawIOBase):
    def __init__(self, raw):
        self.raw = raw
        self.sha256 = hashlib.sha256()
        self.size = 0

    def writable(self):
        return True

    def tell(self):
        return self.size

    def write(self, data):
        self.sha256.update(data)
        self.size += len(data)
        return self.raw.write(data)
```

The upload object is not seekable, so `zipfile` writes each member's size and CRC after its data.
The ZIP only appears in the bucket when its upload is closed, so a partial export never becomes visible.
If anything fails before then, the upload is abandoned and no object is created.
The ZIP must not be closed on an error, since closing it with a member still open raises a different error, which hides the original one.

In a test of this approach, read-only queries of the integration environment's three DIA tables exported 71.3 million rows, or 17.6 GB of Arrow data, into a single 10.1 GB ZIP file in about 12 minutes, with a peak memory use of 922 MB.
The test ran from a laptop, so its time was bound by the upload speed, and the job should run faster in Cloud Run.
Writing one row group per batch instead used 3.8 GB of memory for `DiaObject` alone.
In that test, a `DiaForcedSource` part of a million rows was about 50 MB, while a `DiaSource` part was about 300 MB, which is why parts are split by size.
A ZIP file larger than 4 GiB relies on the ZIP64 extensions, which `zipfile` writes.
The test read the 10.1 GB file back from GCS, including its last part at an offset past 10 GB, without downloading the whole file.

(broader-considerations)=
## Broader considerations

The design above describes how daily exports would be produced.
Offering them to users also raises some wider questions, which are noted here for discussion.

### Analysis outside the Rubin Science Platform

The Rubin Science Platform (RSP) is intended as the main place where users analyze Rubin data, next to the data and with shared tools and services.
Bulk exports make it easier to analyze PPDB data elsewhere instead.
That may suit some users, but it could also work against the aims of the platform, and the balance between the two should be considered.

### Consistency of user copies

Copies of the PPDB kept by users are outside Rubin's control.
A copy that falls behind, or misses an export, diverges from the PPDB, and results derived from it may then differ from results derived from the PPDB itself (see [Accuracy of replicated copies](#accuracy-of-replicated-copies)).
Users should be encouraged to confirm their results against the live PPDB where possible.
Results derived from a private copy, whose state is unknown to others, are also harder to reproduce and cite than results from queries against the PPDB.
The PPDB has a similar problem of its own, since the public `DiaObject` table holds only the current version of each object, and older versions disappear from it as they are replaced.
Users whose copies do not match the PPDB will likely raise questions on the user forums, and tracing the cause in a copy that Rubin cannot see may be difficult.

### Data volume and cost

As of December 2026, the volume of data in the PPDB is modest, but it may grow by several terabytes a year.
The cost of serving the data grows with both its volume and the number of users who download it.
Several hundred independent users could be downloading the data every day, and each full copy or daily export would be served once to each of them.
At that volume, serving full downloads, and possibly even the daily exports, could incur significant and growing costs for Rubin.

### Full copies

Copies built from incremental exports may periodically need to be replaced with a full copy of the PPDB (see [Retention and complete copies](#retention-and-complete-copies)).
Full copies grow with the PPDB, which adds to the cost of serving them, and each user would have to make sure that a full copy and the exports after it are applied consistently.
Some changes may require every user to rebuild from a new full copy, such as a backfilled column that touches every row (see [Handling bulk changes](#handling-bulk-changes)).
A schema change would in principle also require a rebuild, though the schema carried by each Parquet file, read with a schema-on-read approach, may be enough for some changes, such as an added column.
Rubin has no way to notify every user who keeps a local copy that such a rebuild is needed, other than through general announcements.

### Withdrawn data

The exports do not include deleted records, so data that is withdrawn from the PPDB, for example because it was found to be bad, remains in user copies indefinitely.
Rubin has no way to retract data from those copies.
How withdrawn data would be communicated to users is outside the scope of this design.

## Open questions

(performance-concerns)=
### Performance concerns

The export's query filters on the update timestamp, so each day it scans every row of each internal DIA table.
The cost of each export therefore grows with the size of the tables, not with the number of rows that changed in its window.
The tables are clustered on their spatial `geo_point` column, which does not help this query.

Partitioning the tables by the date of `_updated_at` would let the query read only the matching partitions.
Updating a row's `_updated_at` would then move the row to a different partition, so promotion's updates would rewrite rows in older partitions.
Partitioning by date and clustering on other columns is a common pattern in BigQuery.
As long as `geo_point` stays the first clustering column, spatial queries through TAP should not be affected much, but this should be tested.
Partitioning is left out of the first implementation, and may be added later.

(existing-replication-tools)=
### Existing replication tools

The daily exports amount to a custom replication protocol for the PPDB.
Whether an existing replication tool or protocol could be used instead has not been evaluated.

(sso-tables)=
### SSO tables

The SSO tables are not exported.
They are replaced with new copies every day, rather than changed row by row like the DIA tables, so they have no record of which rows were added or changed.
Working out the differences by comparing each new copy with the previous one would be infeasible, so the only option would be to export their complete contents every day.
That would not be a daily export of new and updated data, and is not considered for now.

(retention-and-complete-copies)=
### Retention and complete copies

Daily exports may only be kept for a limited number of days, rather than permanently.
A user who wants to replicate the PPDB from scratch after that, or who missed exports that have since been deleted, would then need a complete copy of the database.
Even if every daily export is kept, a user who starts long after the first one would have to download and apply every daily export since then.
This could mean hundreds of files across many dates, which could be a real burden.
A complete copy of the PPDB as of a given date would avoid this.
Complete copies made from time to time could also serve as checkpoints, from which a user rebuilds a copy that has drifted from the PPDB (see [Accuracy of replicated copies](#accuracy-of-replicated-copies)).
A complete copy must record the watermark to which it corresponds, so that the daily exports after it can be applied on top of it.
Generating such copies for the public is outside the scope of this design.
They would be offered through another route of the download service described in [DMTN-353](https://dmtn-353.lsst.io/), rather than by a separate service.

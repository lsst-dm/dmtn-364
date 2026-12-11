# Daily exports of the Prompt Products Database

```{abstract}
Users of the Prompt Products Database (PPDB) may want to download its data in bulk and keep their own copy up to date, for example to load it into a data lake or analyze it offline in Python.
A daily export of the data published or updated in the PPDB is proposed for this purpose.
The PPDB does not currently record when each row was published, so it cannot select the data for such an export.
The proposed design adds this information, and describes how the exports are produced, structured and downloaded.
Missed and regenerated exports and bulk changes are also covered, as is the choice not to use BigQuery change history.
Broader considerations for users who keep their own copies, such as accuracy, retention and cost, are discussed, followed by open questions.
```

(technical-summary)=
## Technical summary

Once a day, an export writes out the rows created or updated in the PPDB since the previous export.
New timestamp columns in the internal DIA tables record when each row was published or last updated.
The export runs as a Cloud Run job on a fixed schedule, and is not triggered by promotion.
Rows are selected by these timestamps, starting from a high watermark left by the previous export.
Each export is a single ZIP file in Cloud Storage, labeled with a UTC date, holding one or more Parquet files per table and a manifest.
Users will download the exports by date through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
Applied in date order, the exports can reconstruct the complete dataset, as long as every export since the first is available.

(system-overview)=
## System overview

The PPDB is hosted in Google [BigQuery](https://cloud.google.com/bigquery) and holds the contents of the Alert Production Database (APDB) and the alert stream, so that users can analyze this data using SQL.
Data is replicated from the APDB to the PPDB in replica chunks.
Each chunk holds the data written to the APDB during a time window configured in the APDB, typically about 10 minutes.
Each chunk goes through these steps:

- **Write:** The chunk is read from the APDB at USDF and written to Parquet files.
- **Upload:** The Parquet files are uploaded to Google Cloud Storage (GCS).
- **Staging:** The files are loaded into staging tables in BigQuery. Staged data is not visible to users and is not yet part of the production tables.
- **Promotion:** The eligible staged chunks are merged into the production tables. The eligible chunks are the first contiguous run of staged chunks after the last promoted one. Promotion currently runs once a day, but may run more often in the future. When it finishes, it publishes a Pub/Sub message to notify downstream processes.

The production tables are in the `ppdb_internal` dataset and are called the internal tables.
Users query the public tables in the `ppdb_public` dataset through TAP, which exposes the columns listed in `TAP_SCHEMA`.
Most public tables are views of the internal tables.
The public `DiaObject`, however, is a separate table that promotion rebuilds each time.

A row is published when it is added or updated in a public table in the `ppdb_public` dataset.
Promotion is currently the step that publishes rows, so "promoted" and "published" mean much the same thing in this document.
The more general term, "published", is used except where the promotion process itself is meant.

The DIA catalogs are held in these internal tables:

- `DiaObject`
- `DiaSource`
- `DiaForcedSource`

Promotion changes these tables by:

1. Inserting new rows from all of the eligible staged chunks.
2. Filling in `validityEndMjdTai` on the previous version of a DiaObject when a new version arrives.
3. Merging the [update records](https://github.com/lsst/dax_apdb/blob/main/python/lsst/dax/apdb/apdbUpdateRecord.py) from the APDB into existing rows.

Promotion currently performs only these few operations, but more processing may be added to it in the future.

The internal `DiaObject` table keeps every version of each object, and marks the current one with a NULL `validityEndMjdTai`.
The public `DiaObject` table holds only these current versions.

## Problem statement

Some users of the PPDB will want to keep a complete copy of it in their own systems, such as a data lake or a set of Parquet files analyzed in Python.
A complete copy must be kept up to date as the PPDB publishes new data and updates existing rows.
TAP is designed for queries rather than for copying an entire database.
Downloading the whole PPDB again for each update would also not scale as the database grows.
Users require the changes made to the PPDB since their last update, in a form that they can apply to their copies.

The design targets users who replicate the PPDB.
Each daily export holds every row inserted or updated since the previous export, and users apply the exports in turn to keep their copies current.
The exports are explicitly not designed for users who only want recent data, such as the previous night's, which is available from the alert stream or through the TAP service.

### Download service requirements

The exports will be downloaded through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
The service supports files stored in GCS, so the exports will be written to GCS.
DMTN-353 and related discussions set these requirements:

1. The download service should be able to build an export's complete path in GCS from its date.
2. The date should be a UTC date in ISO format with dashes, `YYYY-MM-DD`.
3. Users should be able to download each export as a single file.
4. ZIP is the preferred archive format. ZIP files are widely supported, and a client can retrieve a single table's files without downloading the whole archive.

(limitations-of-the-current-system)=
### Limitations of the current system

The current replication process and table structure hinder the implementation of daily exports.
The PPDB does not record when a row was published or last updated, and updates do not change any of the existing timestamp columns.
The provenance of an updated row's current values cannot be retrieved.
The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it.
Data may be published days after it is processed, because of replication lag or processing delays.
The MJD TAI timestamp columns cannot reliably identify the data published in a given period.
The PPDB therefore cannot tell which rows were published or changed since a given time.
A daily export requires knowing which rows were published or changed, recorded with each row as it is published.

## Proposed solution

The solution adds two timestamp columns to the internal DIA tables, which record when each row was first published and when it was last updated.
Once a day, an export uses these columns to select the rows published or updated since the previous export, and writes them to GCS as a single ZIP file holding Parquet files and a manifest.
Users download the exports by date through the download service, and apply them in order to keep their copies up to date.

### What a daily export represents

The export covers the internal DIA tables but not the SSO tables (see [SSO tables](#sso-tables)), and deleted records are not handled for now.
The APDB cannot currently replicate deletes to the PPDB, and promotion never deletes rows from the internal DIA tables.
The export writes only new and updated rows.

A daily export holds every row created or updated in the PPDB since the previous export was generated.
With one promotion a day, as in the current scheme, this is typically one day's worth of data from that single promotion.
If promotion runs more often, the export holds the data from all of the promotions since the previous export.
The export after a failed one also holds the failed export's rows.
An export holds the current values of each row, not every change made to it.
If a column in a row is updated more than once between two exports, users only see the last value.

Each export is labeled with a UTC date and normally contains the data inserted or updated in the PPDB on that date.
Each date has at most one export in the current scheme.
The date does not represent a `day_obs` or any other astronomical concept.
Rows observed days earlier can appear in an export, as can updates to historical rows made by Alert Production pipelines or other processing.
Because an export can hold rows from earlier nights, the data from a given night should be found by querying the TAP service by visit or by the MJD TAI timestamp columns on the tables.

(sso-tables)=
### SSO tables

The SSO tables are not exported.
Each day the SSO tables are replaced with new copies, instead of changed row by row like the DIA tables, so there is no record of which rows were added or changed.
Comparing each new copy with the previous one would be infeasible, leaving only the option of exporting their complete contents every day.
A complete export every day would not be an export of new and updated data, and is not part of this design.

### The first export

The first export has no previous export, so it will hold all existing data.
As of December 2026, this first export should still be a manageable size for a single download.
Existing data is not split into exports by the dates on which it was originally published.
After the first export, each export holds only the data published since the previous one.
Users who want the complete dataset apply every export in date order, starting with the first.
Complete copies of the PPDB made at later dates are outside the scope of this design (see [Retention and complete copies](#retention-and-complete-copies)).

(timestamp-columns)=
### Timestamp columns

Each internal DIA table gets two new `TIMESTAMP` columns, `_created_at` and `_updated_at`.
The columns are called the "creation timestamp" and the "update timestamp", and are not shown in the public tables or views.
The timestamp columns must be added to the production tables and backfilled for the existing rows.
The timestamps are stored permanently with each row, unlike [BigQuery change history](#comparison-with-bigquery-change-history), which keeps changes for at most 7 days.
With these timestamps, an export can be regenerated later, though it may be missing some rows (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

A complete rebuild of the PPDB from the replicated files would publish every row again.
Every row would get new timestamps, and the times at which the rows were originally published would be lost.
The next export would also hold the entire database.
Complete rebuilds of the PPDB from the replicated files should therefore be avoided once the exports are offered to users.

The promotion process records its start time in UTC and passes it as a query parameter to every statement that writes rows.
Every row from one promotion gets the same timestamp.
An insert sets both `_created_at` and `_updated_at`, and an update sets only `_updated_at`.
A precision of seconds is enough, since promotions run one at a time and start far more than a second apart.

Since an insert also sets the update timestamp, the update timestamp alone selects an export's rows.
The creation timestamp records when each row was first published.
The export also includes a column with the type of operation, `insert` or `update`, called `_operation_type`.
A row created within the export's window is an insert, and any other row is an update.
(The natural name for the operation type column would be `_change_type`, but that name is reserved in BigQuery and cannot be used as a column name.)
The operation type is redundant with the timestamps, but saves users from comparing them.

The `_operation_type` column is not needed for users to upsert rows by primary key.
For appending data, however, it lets the inserts be added directly, and only the updates must be matched against existing rows.
Upserts must use the full primary key from the PPDB schema.
For `DiaObject`, the full primary key is `diaObjectId` together with `validityStartMjdTai`.
Upserting on `diaObjectId` alone would collapse an object's versions into one row.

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

Every statement that inserts or updates rows must set the update timestamp, or the change will never reach an export.
In promotion today, these are the statements that insert new rows, close previous DiaObject versions, and merge update records from the APDB.
Any processing added to promotion later must set the update timestamp too.
Changes made outside promotion, such as data corrections run by hand, are not supported by this design, apart from the bulk changes described in [Handling bulk changes](#handling-bulk-changes).

(diaobject-versions)=
### DiaObject versions

`DiaObject` is exported from the complete internal table, with every version and with `validityEndMjdTai`, which TAP does not show.
A version that is closed appears in the next export as an updated row, next to the new version.
Exporting only the current versions, as in the public table, would make the changes difficult to process downstream.
A new version has a new primary key, since its `validityStartMjdTai` differs.
A user upserting by primary key would add it as a new row and keep the old version too.
Without `validityEndMjdTai`, nothing in the export would show that the old version had been closed.
The user would have to find and replace older versions by `diaObjectId`, and would lose the object's history.

(running-the-export)=
### Running the export

The export is a Cloud Run job, since some exports, such as the first, may take longer than a Cloud Run function allows.
Cloud Scheduler starts the job at 00:00 UTC every day.
The job labels its export with the previous UTC date.
For example, the export that runs at 00:00 UTC on 2026-12-03 is the export for `2026-12-02`.

Changing the export time has serious consequences.
Each export holds all of the data since the previous one, so no data would be missed, but the meaning of the date label would change.

As of December 2026, promotion is scheduled once a day at 22:30 UTC.
The 22:30 schedule gives promotion an hour and a half to finish before the export starts.
Promotion runs in the early evening in Chile, before observing starts.
Each night's data is published on the UTC date on which the night ended.
For example, the data from the night whose `day_obs` is 2026-12-01 is normally in the export for `2026-12-02`.

The job runs on its own schedule and does not wait for a message from promotion.
A failure of the job does not affect promotion.
The job should not be run by hand, except to regenerate an export (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

For each internal DIA table, the job runs a query that selects the rows in its window and adds the `_operation_type` column.
Results are written as one or more Parquet files per table, then packaged along with a manifest into a single ZIP file in the export bucket.
With the approach described in [Technical implementation](#technical-implementation), the ZIP file only appears in the bucket once it is complete, so the download service should never see a partial export.
[File structure](#file-structure) and [Manifest](#manifest) describe the layout of the ZIP file and its manifest.
[Technical implementation](#technical-implementation) describes how the complete archive for a daily export is produced.

(export-window-and-watermark)=
### Export window and watermark

Each export covers a window of update timestamps, which includes the start of the window and excludes its end.
The start of the window is a high watermark: the end of the window from the last successful export operation.
The end of the window is the time at which the next export starts.
Consecutive windows are designed to meet without gaps or overlaps.
Every change after the first export falls in exactly one window, so none is missed, and no window is exported twice.

The export keeps a record of the date and window of each successful export, and the latest window's end is the watermark.
The record is updated only after the ZIP file is written.
A failed export leaves the watermark unchanged, so the next export starts where the failed one would have started.

To avoid data consistency problems and some corner cases, the export refuses to run while a promotion is in progress, and the refused run counts as a missed export (see [Missed and regenerated exports](#missed-and-regenerated-exports)).
The export job can detect a promotion in progress by checking for a running execution of the promotion Cloud Run job.
With promotion scheduled 90 minutes before the export, an overlap between the two should be rare.
If promotion became very frequent, overlaps would be common, and a different strategy may be needed.

A date gets no export when its scheduled export fails, or when its window holds no new or updated rows.
An export fails after a non-transient error, or after transient errors outlast the retries (see [Failures](#failures)).
When a date has no export, the next export picks up any rows, so users do not miss any data.
When the window holds no rows, the export writes no ZIP file, but still records the window and moves the watermark.

Users should not have to probe for exports by date, since an error response such as HTTP 404 could have other causes.
The download service should therefore be capable of listing the available exports, with each one's date and window.
Users can then tell which dates have no export.

(missed-and-regenerated-exports)=
### Missed and regenerated exports

A scheduled export could be missed in several ways:

- The export fails, and its retries are unsuccessful.
- The Cloud Run job or its schedule is down or disabled.
- The PPDB is taking downtime, with all of its services turned off.
- A promotion is in progress when the export starts, so the export does not run.

A missed export leaves its date with no export.
The next scheduled export starts from the unchanged watermark, so it includes the missed export's rows.
A missed export therefore need not be run again by hand.

An export may also have to be regenerated after it was written:

- The export file was lost or corrupted in storage.
- The export file was wrong or incomplete, for example because of a bug in the export.

A regenerated export uses the window recorded for its date, but may be missing some rows.
Each row keeps only the time of its latest change.
A row updated in one window and again in a later one no longer falls in the earlier window.
A regenerated export of the earlier window leaves that row out.
Every row that a regenerated export does include has its current values.
Users still end up with the correct data, since the row is in a later export with its latest values.
Regenerating an export soon keeps the number of missing rows small or even zero, since fewer rows will have been updated again.

(handling-bulk-changes)=
### Handling bulk changes

A bulk change, such as a schema migration that fills in a new column, could touch most or all of the rows in a table.
Setting the update timestamp on those rows would put most of the database in the next daily export.
Exporting that much could work at the current data volume, but may not scale indefinitely.
Leaving the timestamp unchanged causes a different problem.
The new values would not appear in an export until the rows were updated again.
Users would miss the change, and their copies would diverge from the PPDB.
Delivering a bulk change to users may require a mechanism separate from the daily exports.

The APDB replication process fills in default values for new columns that cannot be NULL, but the PPDB does not automatically backfill existing rows.
Rows replicated after the schema migration would carry the default value, while existing rows would be left with NULL.
To avoid a mix of default values and NULLs, the PPDB's schema migration should add the new column and fill in the same default on the existing rows, with a DML statement in BigQuery.
The DML statement should not change `_updated_at`, so the filled-in rows do not appear in the next daily export.
New rows replicated after the migration carry the same default, so old and new rows are consistent.
The new column appears in the daily exports from the next export onward, and the manifest's `schema_version` marks the change.
The filled-in rows are not exported, however, so users' copies of those rows would lack the default value and diverge from the PPDB.
Users would have to rebuild from a complete copy to pick up the change (see [Retention and complete copies](#retention-and-complete-copies)).

(file-structure)=
### File structure

The exports are stored in a GCS bucket that will be called `ppdb-prod-public-exports` in production.
Each type of export has its own folder in the bucket, and the daily exports are stored under `daily`.
Other types of exported data may eventually be kept in the same bucket.

Each daily export is a single ZIP file named for its date, `ppdb-export-<YYYY-MM-DD>.zip`.
There is no folder for each date, so the download service can build the path directly from the date.
The date in the name also keeps downloaded file names unique, so a user who downloads several exports does not end up with many files of the same name.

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

How long the exports are kept in GCS is not decided, though a retention period of 30 days would be reasonable (see [Retention and complete copies](#retention-and-complete-copies)).

Each table's data is written to one or more Parquet files.
The files are named `<table_name>-part-<sequence>.parquet`, where the sequence is a six-digit, zero-padded number starting from `000000`.
After extracting the ZIP file, the files of a table can be read together as one table.
For example, DuckDB reads them with `read_parquet('DiaSource-part-*.parquet')`, and PyArrow with `pyarrow.dataset.dataset()` given the list of files.

Every export has at least one Parquet file for each table, even when a table has no rows in the export's window.
Users can then read every export the same way, without checking which tables are present.
A file with no rows still carries the table's schema.
The Parquet files can use Snappy compression for the widest compatibility, and the codec can be made configurable if desirable.
The Parquet files are already compressed, so the ZIP stores them without further compression.

(manifest)=
### Manifest

Each export includes a manifest, `manifest.json`, as the last file in the ZIP.
The manifest holds metadata about the export and its files.
Users can use it to check that an export is complete and intact, and to notice schema changes, without opening the Parquet files.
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

- `manifest_version` identifies the layout of the manifest, so users can tell when its fields change.
- `date` is the UTC date label of the export.
- `window_start` and `window_end` give the time range of the data in the export, including the start and excluding the end.
- `schema_version` identifies the PPDB schema version in `sdm_schemas`, so users know when the columns change.
- `exported_at` records when the export was written.
- `files` lists the Parquet files in the export, with one entry per file:
  - `name` gives the file's name in the ZIP file.
  - `table` names the table that the file belongs to.
  - `row_count` counts the rows in the file.
  - `size_bytes` gives the file's size in bytes.
  - `sha256` holds the file's SHA-256 checksum, which users can use to verify the file after extracting it from the ZIP file.

Column lists are left out, since each Parquet file carries its own schema, which readers can use in a schema-on-read approach.

(failures)=
### Failures

The export should retry transient errors, such as a timeout or a temporary service outage, a reasonable number of times before failing.
An export that still fails should be clearly logged.

A utility should be provided to regenerate the export for a specific date, when its file was lost, corrupted or wrong.
The utility uses the window recorded for that date, and does not move the watermark.
An export never overwrites an existing file, so a corrupted or wrong file must be deleted before it is replaced.

(comparison-with-bigquery-change-history)=
### Comparison with BigQuery change history

BigQuery can record the [changes made to a table](https://docs.cloud.google.com/bigquery/docs/change-history), once its `enable_change_history` option is set.
The [`CHANGES` function](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/time-series-functions#changes) then returns the rows inserted, updated or deleted within a time range.
An export could select its rows with `CHANGES` instead of the timestamp columns.

Change history has several advantages over the timestamp columns:

1. BigQuery stamps each change with the time at which it was committed. A promotion still in progress when an export starts would not cause rows to be missed.
2. Every change to the table is recorded, wherever it comes from. A statement that failed to set the update timestamp could not cause a change to be missed.
3. Deletes are recorded too, so removed data could in principle be exported (see [Removed data](#removed-data)).
4. The internal tables would not require any new columns.

#### Reasons for not using change history

Change history will not be used, for these reasons:

- **Provenance:** The new timestamp columns described in [Timestamp columns](#timestamp-columns) record when each row was first published and when it was last updated, for as long as the row exists. This provenance is worth keeping in its own right, and change history cannot provide it beyond the time travel window. Every row from a promotion carries the promotion's start time, as if the promotion were a single, instantaneous bulk insert, so rows can be matched with promotion start times. Change history would instead record when each change was committed, which can differ within a single promotion, for instance if it is executed across multiple transactions.
- **Retention:** Changes are only kept for the table's [time travel window](https://docs.cloud.google.com/bigquery/docs/time-travel), at most 7 days. If exports stopped for longer than that, for example during an extended outage, the changes since the last export would be lost.
- **Regeneration:** An export could not be regenerated once its window had left the time travel window. A lost or corrupted file after that could not be replaced.
- **Bulk changes:** Every change is recorded, including bulk changes. A backfill of a column on every row would appear in the next export, with no way to leave it out (see [Handling bulk changes](#handling-bulk-changes)).
- **Fragility:** History is lost when a table is replaced, cloned or restored from a snapshot. Promotion currently swaps in replacement tables, which would lose the history until [DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) removes the table swaps.

The main advantage of change history, stamping changes at commit time, is covered instead by not running the export while a promotion is in progress (see [Export window and watermark](#export-window-and-watermark)).

(technical-implementation)=
### Technical implementation

The table data is streamed from BigQuery results directly into the ZIP file, which is itself streamed to GCS as it is written.
The export is written in Python, with the Google Cloud client libraries, `pyarrow` and the standard `zipfile` module.

For each table, the job runs the query and reads the results as Arrow record batches through the BigQuery Storage Read API.
Each table is split into parts by size rather than by row count, since row sizes differ widely between tables.
A new part starts once the current one reaches `file_bytes`, which is configurable and defaults to 256 MiB.

The Storage Read API returns batches of only a few hundred rows.
Writing each batch as its own row group would leave thousands of row groups in each file.
The Parquet writer keeps the metadata of every row group in memory until it writes the file's footer.
The job therefore buffers the batches, and writes them as one row group once they hold about `row_group_bytes` of Arrow data, which is configurable and defaults to 64 MiB.
Writing larger row groups keeps memory use flat and also makes the files faster to read.

A small wrapper around each ZIP member computes each file's checksum and size as the Parquet data passes through it.
The ZIP is closed only when it is complete, and if anything fails before then, the upload is abandoned and no object is created.
The upload also fails if the file already exists, so an export never overwrites one.
The main parts of the code are shown in [Appendix: Export code](#appendix-export-code).

In a test of the streaming approach, read-only queries of the three DIA tables in the integration environment exported 71.3 million rows into a single 10.1 GB ZIP file.
The rows held 17.6 GB of Arrow data in memory, before Parquet compression.
The export took about 12 minutes, with a peak memory use of 922 MB.
The test was run locally, so its time was bound by the upload speed, and the job should run faster in Cloud Run.
A `DiaForcedSource` part of a million rows was about 50 MB, while a `DiaSource` part was about 300 MB, which is why parts are split by size.

#### Reasons for not using EXPORT DATA

A more typical approach would use the BigQuery `EXPORT DATA` statement, which writes a query's results to GCS as Parquet files.
The job would then copy the files into the ZIP.
`EXPORT DATA` was not used because of these drawbacks:

1. Every file is written to GCS twice, once by BigQuery and again when it is copied into the ZIP.
2. The temporary files must be cleaned up, including after a failed export.
3. BigQuery decides how many files to write and how large they are, and may write many small files.

(broader-considerations)=
## Broader considerations

Offering the exports to users raises wider questions, noted here for discussion.

(accuracy-of-replicated-copies)=
### Accuracy of replicated copies

A user's copy of the PPDB is outside the control of the PPDB operators, and is only as accurate as the exports applied to it and the way they were applied.
Copies can become incomplete or inaccurate in several ways.
A user may fall behind, miss an export or apply one twice, or apply updates without the full primary key.
A schema change may be handled incorrectly, or a regenerated export may be missing rows.
Experience with other incremental replication protocols suggests that copies will eventually drift from their source, whatever the cause.
The manifest's row counts and checksums help detect some of these problems, but not all of them.

A copy that no longer matches the PPDB could affect the scientific results derived from it.
Users should be encouraged to confirm their results against the live PPDB through TAP where possible.
Results from a private copy, whose state others cannot know, are also harder to reproduce and cite.
If a user seeks help with a copy that does not match the PPDB, the cause may be difficult to find, since the operators cannot see the copy.

(retention-and-complete-copies)=
### Retention and complete copies

Daily exports may only be kept for a limited number of days, rather than permanently.
A user who wants to replicate the PPDB from scratch after that would then need a complete copy of the database.
So would a user who missed exports that have since been deleted.
Even if every export is kept, a user who starts long after the first one would have to download and apply every export since then, possibly hundreds of files.
Downloading and applying that many files would burden the user, and serving them would burden the download service.
A complete copy of the PPDB as of a given date would avoid this burden, and would let users whose data has drifted from the PPDB start again from a checkpoint.

A complete copy must record its watermark, so that the daily exports after it can be applied on top of it.
Each user would have to apply a complete copy and the exports after it consistently.
Complete copies grow with the PPDB, which adds to the cost of serving them (see [Data volume and cost](#data-volume-and-cost)).
Some changes may require every user to rebuild from a new complete copy, such as a backfilled column that touches every row (see [Handling bulk changes](#handling-bulk-changes)).
A schema change would in principle also require a rebuild.
For some changes, such as an added column, the schema carried by each Parquet file may be enough, read with a schema-on-read approach.
Users would have to be told when a rebuild is needed.

Complete copies could be offered through another route of the download service described in [DMTN-353](https://dmtn-353.lsst.io/), rather than by a separate service.

(data-volume-and-cost)=
### Data volume and cost

As of December 2026, the PPDB's data volume is modest, but it may grow by roughly several terabytes a year.
The `DiaSource` table alone, at about 10 million new rows a day of about 500 bytes each, may gain roughly 2 TB a year.
The cost of serving the data grows with both its volume and the number of users who download it.
For example, if several hundred users each downloaded a daily export of a few gigabytes, the download service would serve on the order of a terabyte every day.
In a scenario with several hundred daily downloads, serving complete copies, and possibly even the daily exports, would add significant data transfer costs.

(removed-data)=
### Removed data

The exports do not include deleted records.
Data removed from the PPDB therefore remains in copies made earlier.
How removed data would be propagated to users is outside the scope of this design.

## Open questions

(performance-concerns)=
### Performance concerns

The export's query filters on the update timestamp, so each day it scans every row of each internal DIA table.
The cost of each export grows with the size of the tables, not with the number of rows changed in its window.
The tables are clustered on their spatial `geo_point` column, which does not help the export's query.

Partitioning the tables by the date of `_updated_at` would let the query read only the matching partitions.
Updating a row's `_updated_at` would then move the row to another partition, so updates would rewrite rows in older partitions.
Partitioning by date and clustering on other columns is a common pattern in BigQuery.
Spatial queries through TAP should not be affected much, as long as `geo_point` stays the first clustering column, but the effect should be tested.
Partitioning is left out of the first implementation, and may be added later.

(existing-replication-tools)=
### Existing replication tools

The daily exports amount to a custom replication protocol for the PPDB.
Whether an existing replication tool or protocol could be used instead has not been evaluated.
Open table formats such as Apache Iceberg and Delta Lake are likely candidates.
A table published to GCS in an open table format gives readers snapshots, incremental reads of changes, and schema evolution natively.
BigQuery also supports tables in the Iceberg format.

(appendix-export-code)=
## Appendix: Export code

This simplified code shows the export described in [Technical implementation](#technical-implementation).
The job opens the ZIP on top of a streaming upload to the bucket, writes each table's data into it, and then adds the manifest as the last member:

```python
with export_blob.open(
    "wb", content_type="application/zip", if_generation_match=0
) as gcs_file:
    # The ZIP is closed only on success, so an error abandons the upload.
    zip_file = zipfile.ZipFile(gcs_file, "w", compression=zipfile.ZIP_STORED)
    for table in TABLES:
        manifest["files"].extend(
            write_table_data(zip_file, table, file_bytes, row_group_bytes)
        )
    zip_file.writestr("manifest.json", json.dumps(manifest, indent=2))
    zip_file.close()
```

The `if_generation_match=0` condition makes the upload fail if the file already exists.

Each table's rows are split into parts by size:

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
        batches.close()
    entries.append(part.close())
    return entries
```

The first part is opened before any rows are read, so a table with no rows still gets a file.
A new part is opened only when there is a batch to write, so no empty part is left at the end.

Each part is a member of the ZIP, written with `pyarrow.parquet.ParquetWriter`, which buffers the batches into row groups:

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

`HashingWriter` is the small wrapper that computes each file's checksum and size.
The upload object is not seekable, so `zipfile` writes each member's size and CRC after its data.

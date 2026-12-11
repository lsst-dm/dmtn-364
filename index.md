# Daily exports of the Prompt Products Database

```{abstract}
Users of the Prompt Products Database (PPDB) may want to download its data in bulk and keep their own copy up to date, for example to load it into a data lake or analyze it offline in Python.
A daily export of the data published or updated in the PPDB is proposed for this purpose.
The PPDB does not currently record when each row was published, so it cannot select the data for such an export.
The proposed design adds this information, and describes how the exports are produced, structured and downloaded.
It also covers missed and regenerated exports and bulk changes, and explains why BigQuery change history is not used instead.
Broader considerations for users who keep their own copies, such as accuracy, retention and cost, are discussed, followed by open questions.
```

(technical-summary)=
## Technical summary

Once a day, an export writes out the records created or updated in the PPDB since the previous export.
New timestamp columns in the internal DIA tables record when each row was published or last updated.
The export runs as a Cloud Run job on a fixed schedule, independent of promotion.
It selects rows by these timestamps, starting from a high watermark left by the previous export.
Each export is a single ZIP file in Cloud Storage, labeled with a UTC date, holding one or more Parquet files per table and a manifest.
Users will download the exports by date through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
Applied in date order, the exports can reconstruct the complete dataset, as long as every export since the first is available.

(system-overview)=
## System overview

The PPDB is hosted in Google [BigQuery](https://cloud.google.com/bigquery).
It holds the contents of the Alert Production Database (APDB) and the alert stream, so that users can analyze this data using SQL.
Data is replicated from the APDB to the PPDB in replica chunks.
Each chunk holds the data written to the APDB during a time window configured in the APDB, typically about 10 minutes.
Each chunk goes through these steps:

- **Write:** The chunk is read from the APDB at USDF and written to Parquet files.
- **Upload:** The Parquet files are uploaded to Google Cloud Storage (GCS).
- **Staging:** The files are loaded into staging tables in BigQuery. Staged data is not visible to users and is not yet part of the production tables.
- **Promotion:** Promotion merges the eligible staged chunks into the production tables. The eligible chunks are the first contiguous run of staged chunks after the last promoted one. Promotion currently runs once a day, but may run more often in the future. When it finishes, it publishes a Pub/Sub message to notify downstream processes.

The production tables are in the `ppdb_internal` dataset and are called the internal tables below.
Users query the public tables in the `ppdb_public` dataset through TAP, which exposes the columns listed in `TAP_SCHEMA`.
Most public tables are views of the internal tables.
The public `DiaObject`, however, is a separate table that promotion rebuilds each time.

A record is said to be published when it is added or updated in a public table in the `ppdb_public` dataset.
Promotion is currently the step that publishes records, so "promoted" and "published" mean much the same thing below.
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
Such a copy must be kept up to date as promotion publishes new data and updates existing rows.
TAP is designed for queries rather than for copying an entire database.
Downloading the whole PPDB again for each update would also not scale as the database grows.
Users therefore require the changes made to the PPDB since their last update, in a form that they can apply to their copies.

The design targets this replication use case.
Each daily export holds every row inserted or updated since the previous export, and users apply the exports in turn to keep their copies current.
The exports are explicitly not designed for users who only want recent data, such as the previous night's.
That data is available from the alert stream or through the TAP service.

### Download service requirements

The exports will be downloaded through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
That technote and related discussions set these requirements:

1. The download service should be able to build an export's complete path in cloud storage from its date.
2. The date should be a UTC date in ISO format with dashes, `YYYY-MM-DD`.
3. Users should be able to download each export as a single file.
4. ZIP is the preferred archive format. It is widely supported, and a client can retrieve a single table's files without downloading the whole archive.

(limitations-of-the-current-system)=
### Limitations of the current system

Several limitations of the current replication process and table structure hinder the implementation of daily exports:

1. The PPDB does not record when a row was published or last updated. Updates do not change any of the existing timestamp columns. The provenance of an updated row's current values therefore cannot be retrieved.
2. The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it. Data may be published days after it is processed, because of replication lag, a chunk that fails to stage, or a stuck chunk holding back later ones. These timestamps therefore cannot reliably identify the data published in a given period.
3. [BigQuery change history](https://docs.cloud.google.com/bigquery/docs/change-history) only keeps changes for the table's time travel window, at most 7 days. It is compared with this design in [Comparison with BigQuery change history](#comparison-with-bigquery-change-history).

In short, the PPDB cannot reliably tell which rows were published or changed since a given time.
A daily export requires this information, recorded with each row as it is published.

## Proposed solution

An initial implementation of the design is in progress in [DM-56958](https://rubinobs.atlassian.net/browse/DM-56958).

The production database will be rebuilt from scratch with the new columns.
The first export after the rebuild has no previous export, so it will hold all existing data.
As of December 2026, this first export should still be a manageable size for a single download.
Existing data is not split into exports by the dates on which it was originally published.
After the first export, each export holds only the data published since the previous one.
Consumers who want the complete dataset apply every export in date order, starting with the first.
Complete copies of the PPDB made at later dates are outside the scope of this design (see [Retention and complete copies](#retention-and-complete-copies)).

### What a daily export represents

The export covers the internal DIA tables.
It does not cover the SSO tables (see [SSO tables](#sso-tables)) or deleted records.
The APDB cannot currently replicate deletes to the PPDB, and promotion never deletes rows from the internal DIA tables.
The export therefore only writes new and updated rows.

A daily export holds all of the data that went into the PPDB since the previous export was generated.
This is every row created or updated in the PPDB in that time.
With one promotion a day, as in the current scheme, an export typically holds the data from that single promotion.
If promotion runs more often, the export holds the data from all of the promotions since the previous export.
An export may also include updates to historical records, applied by Alert Production or other processing pipelines and published with the new data.
It is typically one day's worth of data, but may hold more, for example after a failed export, whose rows carry over into the next one.

Each export is labeled with a UTC date.
It normally holds the data inserted or updated in the PPDB on that date, and each date has at most one export.
Review of this design may refine this choice.
The date does not represent an observing night, a `day_obs`, or any other astronomical concept.
The exports make no attempt to group the data in any other way.
Users must be told this, for example in the download service's documentation, since many will expect otherwise.
In particular, astronomers may read the date as a `day_obs`.
The export for a date, however, typically holds the night whose `day_obs` is the day before (see [Running the export](#running-the-export)).
An export can also hold rows observed days earlier, and updated rows from much earlier.
Users who want the data from a given night should use the alert stream or the TAP service instead.

An export holds the current values of each row, not every change made to it.
A value that a row held only briefly, such as before a second update between two exports, never appears in an export.
Such a value is also no longer visible through TAP.

(timestamp-columns)=
### Timestamp columns

Each internal DIA table gets two `TIMESTAMP` columns, `_created_at` and `_updated_at`.
They are called the creation timestamp and the update timestamp below, and are not shown in the public tables.
Unlike BigQuery change history, they last as long as the row.
An export can therefore be regenerated later, though it may be missing some rows (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

A complete rebuild of the PPDB from the replicated files would publish every row again.
Every row would get new timestamps, and the times at which the rows were originally published would be lost.
The next export would also hold the entire database.
Once the exports are offered to users, complete rebuilds of the PPDB from the replicated files should therefore be avoided.

Promotion records its start time in UTC and passes it as a query parameter to every statement that writes rows.
Every row from one promotion therefore gets the same timestamp.
An insert sets both `_created_at` and `_updated_at`, and an update sets only `_updated_at`.
A precision of seconds is enough, since promotions run one at a time and start far more than a second apart.

Since an insert also sets the update timestamp, the update timestamp alone selects an export's rows.
The creation timestamp records when each row was first published.
It lets the export add an `_operation_type` column, with the value `insert` for a row created within the export's window, and `update` otherwise.
This column is redundant with the timestamps, but saves consumers from working it out.
The more natural name, `_change_type`, is reserved in BigQuery, so `_operation_type` was chosen instead.

Consumers that upsert rows by primary key do not need `_operation_type`.
Consumers that only append data can use it to add the inserts directly, and match only the updates against existing rows.
Upserts must use the full primary key from the PPDB schema.
For `DiaObject`, this is `diaObjectId` together with `validityStartMjdTai`.
Upserting on `diaObjectId` alone would collapse an object's versions into one row.

A row can be inserted and then updated within the same window, by one promotion or by two.
For example, a DiaObject version may be closed by a newer version from a later chunk.
The export holds such a row once, with its final values, as an insert.
This is correct, since consumers will see the row for the first time.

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
These statements are the promotion steps listed in the [System overview](#system-overview), and any steps added to promotion later.
Changes made outside promotion, such as data corrections run by hand, are not supported by this design, apart from the bulk changes described in [Handling bulk changes](#handling-bulk-changes).

[DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) changes promotion to write the internal tables in a single transaction, and is likely to be implemented first.
Although not strictly required, it would simplify the export.
The timestamp columns would then not have to be carried through table swaps and copies.

(columns-and-diaobject-versions)=
### Columns and DiaObject versions

Each table is exported with the columns that TAP shows to users, as listed in `TAP_SCHEMA`.
The export adds `_created_at`, `_updated_at` and `_operation_type`.
It reads from the internal tables rather than the public ones.

`DiaObject` is exported from the complete internal table, with every version and with `validityEndMjdTai`, which TAP does not show.
A version that has been closed then appears in the next export as an updated row, next to the new version.
Exporting only the current versions, as in the public table, would make the changes difficult to process downstream.
A new version has a new primary key, since its `validityStartMjdTai` differs.
A consumer upserting by primary key would add it as a new row and keep the old version too.
Without `validityEndMjdTai`, nothing in the export would show that the old version had been closed.
The consumer would have to find and replace older versions by `diaObjectId`, and would lose the object's history.

(running-the-export)=
### Running the export

The export is a Cloud Run job, since some exports, such as the first, may take longer than a Cloud Run function allows.
Cloud Scheduler starts the job at 00:00 UTC every day.
The job labels its export with the previous UTC date.
For example, the export that runs at 00:00 UTC on 2026-12-03 is the export for `2026-12-02`.

As of December 2026, promotion is scheduled once a day at 22:30 UTC.
This gives promotion an hour and a half to finish before the export starts.
With one promotion a day, each export holds all of the data from that day's promotion.
The export also handles any number of promotions a day, since it holds whatever all of them published since the previous export.
Promotion runs in the early evening in Chile, before observing starts.
Each night's data is therefore published on the UTC date on which the night ended.
For example, the data from the night whose `day_obs` is 2026-12-01 is normally in the export for `2026-12-02`.

The export does not depend on promotion, and does not wait for a message from it.
A failed export does not affect promotion.
The export should not be run by hand, except to regenerate an export whose file was lost, corrupted or wrong (see [Failures](#failures)).

For each internal DIA table, the job runs a query that selects the rows in its window and adds the `_operation_type` column.
It writes the results as one or more Parquet files.
It then packages the files for all of the tables, with a manifest, into a single ZIP file in the export bucket.
The ZIP file only appears in the bucket once it is complete, so the download service never sees a partial export.
[File structure](#file-structure) and [Manifest](#manifest) describe the layout of the ZIP file and its manifest.
[Technical implementation](#technical-implementation) describes how they are produced.

(export-window-and-watermark)=
### Export window and watermark

Each export covers a window of update timestamps, from its start, inclusive, to its end, exclusive.
The start of the window is a high watermark: the end of the previous successful export's window.
The end of the window is the time at which the export starts.
Consecutive windows therefore meet without gaps or overlaps.
No change made after the first export is missed, and no window is exported twice.

For now, the watermark is kept in a small JSON file in the export bucket.
It could instead be kept in the chunk tracking database, next to the promotion log described below, where the download service could also read the list of exports.
The file records the date and window of each successful export, and the latest window's end is the watermark.
The export updates the file only after writing its ZIP file.
A failed export leaves the watermark unchanged, so the next export starts where the failed one would have started.

A promotion still running when an export starts would break this.
Its rows carry its start time, which may fall before the end of the export's window.
The export cannot see those rows, however, until the promotion commits.
The export would then move the watermark past them, and no later export would include them.
To prevent this, the export should end its window at the start time of any promotion still in progress.
That promotion's rows then fall into the next window.
This requires a record of promotion runs, which the PPDB does not keep today.
[DM-57260](https://rubinobs.atlassian.net/browse/DM-57260) adds a promotion log to the chunk tracking database, which the export could check.
A promotion that crashes or times out may leave its record marked as running.
The export should treat such a record as a failed run once it is older than the promotion's timeout, so that it does not hold back every later export.
With promotion scheduled 90 minutes before the export, the overlap should be rare.

The download service builds an export's path from its date, so each date has at most one export.
A date gets no export when its scheduled export fails, or when its window holds no new or updated rows.
In both cases, the next export picks up any rows, so consumers do not miss any data.
When the window holds no rows, the export writes no ZIP file, but still records the window and moves the watermark.

Users should not have to probe for exports by date, since an error response such as HTTP 404 could have other causes.
The download service should therefore list the available exports, with each one's date and window.
Users can then tell which dates have no export.

(missed-and-regenerated-exports)=
### Missed and regenerated exports

Under normal conditions, each export runs on schedule, and no export is missed or has to be made again.

A scheduled export can be missed in several ways:

- The export fails, and its retries fail too.
- The Cloud Run job or its schedule is down or disabled.
- The PPDB is taking downtime, with all of its services turned off.

A missed export leaves its date with no export.
The next scheduled export starts from the unchanged watermark, so it includes the missed export's rows.
A missed export is therefore not run again by hand.

An export may also have to be regenerated after it was written:

- The export file was lost or corrupted in storage.
- The export file was wrong or incomplete, for example because of a bug in the export.

A regenerated export uses the window recorded for its date, but may be missing some rows.
Each row keeps only the time of its latest change.
A row updated in one window and again in a later one therefore no longer falls in the earlier window.
A regenerated export of the earlier window leaves that row out, unless the row was created in that window.
Every row that a regenerated export does include has its current values.
Consumers still end up with the correct data, since the row is in a later export with its latest values.
Regenerating an export soon keeps the number of missing rows small, since fewer rows will have been updated again.

Since a regenerated export could be missing rows, a date that already has an export is only exported again to replace a lost, corrupted or wrong file.
Including exactly the original rows would require a log of every update with the time of the promotion that made it.

(handling-bulk-changes)=
### Handling bulk changes

A bulk change, such as a schema migration that fills in a new column, could touch most or all of the rows in a table.
If it set the update timestamp on those rows, the next daily export would contain most of the database.
This could work at the current data volume, but it will not scale.
Leaving the timestamp unchanged causes a different problem.
The new values would not appear in an export until the rows were updated again.
Consumers would miss the change, and their copies would diverge from the PPDB.
Bulk changes may therefore require a way to reach consumers that does not rely on the daily exports alone.

The APDB fills in default values for new columns that cannot be NULL, but the PPDB does not backfill existing rows.
Rows replicated after the schema migration would carry the default value, while existing rows would be left with NULL.
To avoid this mix, the PPDB's schema migration should add the new column and fill in the same default on the existing rows, with a DML statement in BigQuery.
This statement should not change `_updated_at`, so the rows it fills in do not appear in the next daily export.
Rows that the APDB replicates after its own migration carry the same default, which harmlessly repeats the value already in the PPDB.
The new column appears in the daily exports from the next export onward, and the manifest's `schema_version` marks the change.
The filled-in rows are not exported, however, so consumers' copies of those rows would lack the default value and diverge from the PPDB.
Consumers would have to rebuild from a complete copy to pick up the change (see [Retention and complete copies](#retention-and-complete-copies)).

(file-structure)=
### File structure

The exports are stored in a GCS bucket that will be called `ppdb-prod-public-exports` in production.
Each type of export has its own folder in the bucket, and the daily exports are in `daily`.
Other types of exported data may eventually be kept in the same bucket.

Each daily export is a single ZIP file named for its date, `daily/ppdb-export-<YYYY-MM-DD>.zip`.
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

How long the exports are kept in GCS is not decided (see [Retention and complete copies](#retention-and-complete-copies)).

The data for each table is in one or more Parquet files, with the columns described in [Columns and DiaObject versions](#columns-and-diaobject-versions).
The files are named `<table_name>-part-<sequence>.parquet`, where the sequence is a six-digit, zero-padded number starting from `000000`.
A small table usually has a single file, and a large one may be split into several.
Common Parquet readers can read a table's files together as one table.

Every export has at least one Parquet file for each table, even when a table has no rows in the export's window.
Consumers can then read every export the same way, without checking which tables are present.
A file with no rows still carries the table's schema, and a missing file always means that the export is incomplete.
The Parquet files use Snappy compression for the widest compatibility, and the codec can be made configurable if necessary.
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
Consumers can use the checksum to verify each part after extracting it from the ZIP file.
Column lists are left out, since each Parquet file carries its own schema, which readers can use in a schema-on-read approach.

(failures)=
### Failures

The export should recover gracefully from errors where possible.
Transient errors, such as a timeout or a temporary service outage, should be retried a reasonable number of times.
An export that still fails should be clearly logged.
Its rows are not lost, since the next scheduled export picks them up from the unchanged watermark (see [Missed and regenerated exports](#missed-and-regenerated-exports)).

A utility should be provided to regenerate the export for a specific date, when its file was lost, corrupted or wrong.
It uses the window recorded for that date, and does not move the watermark.
An export never overwrites an existing file, so a corrupted or wrong file must be deleted before it is replaced.

(comparison-with-bigquery-change-history)=
### Comparison with BigQuery change history

BigQuery can record the [changes made to a table](https://docs.cloud.google.com/bigquery/docs/change-history), once its `enable_change_history` option is set.
The [`CHANGES` function](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/time-series-functions#changes) then returns the rows inserted, updated or deleted within a time range.
An export could select its rows with `CHANGES` instead of the timestamp columns.

Change history has several advantages over the timestamp columns:

1. BigQuery stamps each change with the time at which it was committed. A promotion still in progress when an export starts would not be a problem, so the export would not depend on a promotion log.
2. Every change to the table is recorded, wherever it comes from. A statement that failed to set the update timestamp could not cause a change to be missed.
3. Deletes are recorded too, so withdrawn data could in principle be exported (see [Withdrawn data](#withdrawn-data)).
4. The internal tables would not require any new columns.

#### Reasons for not using change history

Change history will not be used, for these reasons:

- **Provenance:** The timestamp columns record when each row was first published and when it was last updated, for as long as the row exists. This provenance is worth keeping in its own right, and change history cannot provide it beyond the time travel window. Every row from a promotion carries the promotion's start time, as if the promotion were a single, instantaneous bulk insert, so rows can be matched with promotion start times. Change history would instead record when each change was committed, which can differ within a single promotion, for instance if it is executed across multiple transactions.
- **Retention:** Changes are only kept for the table's [time travel window](https://docs.cloud.google.com/bigquery/docs/time-travel), at most 7 days. If exports stopped for longer than that, for example during an extended outage, the changes since the last export would be lost. They could only be recovered by rebuilding every user's copy from a complete copy.
- **Regeneration:** An export could not be regenerated once its window had left the time travel window. A lost or corrupted file after that could not be replaced.
- **Bulk changes:** Every change is recorded, including bulk changes. A backfill of a column on every row would appear in the next export, with no way to leave it out (see [Handling bulk changes](#handling-bulk-changes)).
- **Fragility:** History is lost when a table is replaced, cloned or restored from a snapshot. Promotion currently swaps in replacement tables, which would lose the history until [DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) removes the table swaps. Any later migration that recreates a table would also lose it.

The main advantage of change history, stamping changes at commit time, is covered instead by checking the promotion log (see [Export window and watermark](#export-window-and-watermark)).

(technical-implementation)=
### Technical implementation

The export streams each table's query results straight into the ZIP, and streams the ZIP to GCS as it is written.
It is written in Python, with the Google Cloud client libraries, `pyarrow` and the standard `zipfile` module.

A more typical approach would use the BigQuery `EXPORT DATA` statement, which writes a query's results to GCS as Parquet files.
The job would then copy the files into the ZIP.
`EXPORT DATA` was rejected because of these drawbacks:

1. Every file is written to GCS twice, once by BigQuery and again when it is copied into the ZIP.
2. The temporary files must be cleaned up, including after a failed export.
3. BigQuery decides how many files to write and how large they are, and may write many small files.

For each table, the job runs the query and reads the results as Arrow record batches through the BigQuery Storage Read API.
Each table is split into parts by size rather than by row count, since row sizes differ widely between tables.
A new part starts once the current one reaches `file_bytes`, 256 MiB by default.
A table with no rows still gets one Parquet file, with the schema but no rows.

The Storage Read API returns batches of only a few hundred rows.
Writing each batch as its own row group would leave thousands of row groups in each file.
The Parquet writer keeps their metadata in memory until it writes the file's footer.
The job therefore buffers the batches, and writes them as one row group once they hold about `row_group_bytes` of Arrow data, 64 MiB by default.
This keeps memory use flat, and also makes the files faster to read.

A small wrapper around each ZIP member computes each file's checksum and size as the Parquet data passes through it.
The ZIP only appears in the bucket when its upload is closed, so a partial export never becomes visible.
If anything fails before then, the upload is abandoned and no object is created.
The upload also fails if the file already exists, so an export never overwrites one.
The main parts of the code are shown in [Appendix: Export code](#appendix-export-code).

In a test of this approach, read-only queries of the three DIA tables in the integration environment exported 71.3 million rows into a single 10.1 GB ZIP file.
The rows held 17.6 GB of Arrow data.
The export took about 12 minutes, with a peak memory use of 922 MB.
The test ran from a laptop, so its time was bound by the upload speed, and the job should run faster in Cloud Run.
A `DiaForcedSource` part of a million rows was about 50 MB, while a `DiaSource` part was about 300 MB, which is why parts are split by size.

(broader-considerations)=
## Broader considerations

The design above describes how the daily exports would be produced.
Offering them to users also raises wider questions, noted here for discussion.

(accuracy-of-replicated-copies)=
### Accuracy of replicated copies

A user's copy of the PPDB is outside Rubin's control.
It is only as accurate as the exports applied to it, and the way they were applied.
A copy can become incomplete or inaccurate in several ways.
It may fall behind, an export may be missed or applied twice, or updates may be applied without the full primary key.
A schema change may be handled incorrectly, or a regenerated export may be missing rows.
Experience with other incremental replication protocols suggests that such a copy will eventually drift from its source, whatever the cause.
The manifest's row counts and checksums help detect some of these problems, but not all of them.

A copy that no longer matches the PPDB could affect the scientific results derived from it.
Users should be encouraged to confirm their results against the live PPDB through TAP where possible.
Results from a private copy, whose state others cannot know, are also harder to reproduce and cite.
If a user seeks help with a copy that does not match the PPDB, the cause may be difficult to find, since Rubin cannot see the copy.

(retention-and-complete-copies)=
### Retention and complete copies

Daily exports may only be kept for a limited number of days, rather than permanently.
A user who wants to replicate the PPDB from scratch after that would then need a complete copy of the database.
So would a user who missed exports that have since been deleted.
Even if every export is kept, a user who starts long after the first one would have to download and apply every export since then.
This could mean hundreds of files, which could be a real burden.
A complete copy of the PPDB as of a given date would avoid this.
A copy that has drifted from the PPDB may also need to be replaced with a complete copy from time to time, as a checkpoint.

A complete copy must record its watermark, so that the daily exports after it can be applied on top of it.
Each user would have to apply a complete copy and the exports after it consistently.
Complete copies grow with the PPDB, which adds to the cost of serving them (see [Data volume and cost](#data-volume-and-cost)).
Some changes may require every user to rebuild from a new complete copy, such as a backfilled column that touches every row (see [Handling bulk changes](#handling-bulk-changes)).
A schema change would in principle also require a rebuild.
For some changes, such as an added column, the schema carried by each Parquet file may be enough, read with a schema-on-read approach.
Users would have to be told when a rebuild is needed.

Generating complete copies for the public is outside the scope of this design.
They would be offered through another route of the download service described in [DMTN-353](https://dmtn-353.lsst.io/), rather than by a separate service.

(data-volume-and-cost)=
### Data volume and cost

As of December 2026, the PPDB's data volume is modest, but it may grow by roughly several terabytes a year.
The cost of serving the data grows with both its volume and the number of users who download it.
For example, if several hundred users each downloaded a daily export of a few gigabytes, Rubin would serve on the order of a terabyte every day.
Serving complete copies, and possibly even the daily exports, could then incur significant and growing costs for Rubin.

### Withdrawn data

The exports do not include deleted records.
Data withdrawn from the PPDB, for example because it was found to be bad, therefore remains in user copies indefinitely.
Rubin has no way to retract data from those copies.
How withdrawn data would be communicated to users is outside the scope of this design.

## Open questions

(performance-concerns)=
### Performance concerns

The export's query filters on the update timestamp, so each day it scans every row of each internal DIA table.
The cost of each export therefore grows with the size of the tables, not with the number of rows changed in its window.
The tables are clustered on their spatial `geo_point` column, which does not help this query.

Partitioning the tables by the date of `_updated_at` would let the query read only the matching partitions.
Updating a row's `_updated_at` would then move the row to another partition, so updates would rewrite rows in older partitions.
Partitioning by date and clustering on other columns is a common pattern in BigQuery.
Spatial queries through TAP should not be affected much, as long as `geo_point` stays the first clustering column, but this should be tested.
Partitioning is left out of the first implementation, and may be added later.

(existing-replication-tools)=
### Existing replication tools

The daily exports amount to a custom replication protocol for the PPDB.
Whether an existing replication tool or protocol could be used instead has not been evaluated.
Open table formats such as Apache Iceberg and Delta Lake are likely candidates.
A table published in such a format to cloud storage gives readers snapshots, incremental reads of changes, and schema evolution natively.
BigQuery also supports tables in the Iceberg format.
These formats would not fit the download service's requirement of a single file per date, however.

(sso-tables)=
### SSO tables

The SSO tables are not exported.
They are replaced with new copies every day, rather than changed row by row like the DIA tables.
They therefore have no record of which rows were added or changed.
Comparing each new copy with the previous one would be infeasible, so the only option would be to export their complete contents every day.
That would not be a daily export of new and updated data, and is not considered for now.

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

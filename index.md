# Daily exports of the Prompt Products Database

```{abstract}
Users of the Prompt Products Database (PPDB) may want to download its data in bulk and keep their own copy up to date, for example to load it into a data lake or for offline analysis in a Python environment.
The proposed design for daily exports of the PPDB writes out the records added or changed by each day's promotion.
New timestamp columns in the DIA tables record when promotion created or last updated each row.
After each promotion, the rows with that day's timestamps are written to a single ZIP file, with one or more Parquet files per table and a manifest.
Users will download the exports by date through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
Applied in date order, the daily exports reconstruct the complete dataset.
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
- **Promotion:** Once a day, promotion merges the eligible staged chunks into the production tables. Promotion is ordered, so the eligible chunks are the first contiguous run of staged chunks after the last promoted one. When it finishes, promotion publishes a Pub/Sub message to notify downstream processes.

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

Users of the PPDB may want to get its data in bulk, outside of TAP queries, for example to load it into their own systems such as a data lake.
They may want a complete, up-to-date copy of the database, or only the records published on certain dates.

### Download service requirements

The exports will be downloaded through the service described in [DMTN-353](https://dmtn-353.lsst.io/).
That technote sets these requirements, some of which emerged from related discussions:

1. The download service should be able to build an export's complete path in cloud storage from its date.
2. The date should be a UTC date in ISO format with dashes, `YYYY-MM-DD`.
3. Users should be able to download each export as a single file.
4. ZIP is the preferred archive format. It is widely supported, and a client, such as the download service itself, can retrieve a single table's files without downloading the whole archive.

### Limitations of the current system

The PPDB's current replication process and table structure have these limitations for a daily export:

1. The PPDB does not record when a row was promoted or last updated. Updates do not change any of the existing timestamp columns.
2. The existing MJD TAI timestamp columns record when data was observed or processed in Alert Production, not when the PPDB published it. Promotion can come days after processing, because of replication lag, a chunk that fails to stage, or a stuck chunk holding back later ones. It would therefore be difficult to tie the data published on a given day to a range of these timestamps.
3. [BigQuery change history](https://cloud.google.com/bigquery/docs/change-history) only keeps changes for the 7-day time travel window, so an export built on it would be impossible to regenerate after that, for example if the export file were lost or corrupted. It would also have to be turned on for every exported table, and promotion currently loses a table's change history when it swaps in a replacement table. [DM-57259](https://rubinobs.atlassian.net/browse/DM-57259) will remove the table swaps, but the 7-day limit would remain.

In short, the PPDB cannot reliably tell which rows were published or changed on a given day.
A daily export requires that information, recorded with each row as it is published.

## Proposed solution

None of the proposed design has been implemented yet.
Promotion will mark every row it inserts or updates in the internal DIA tables with new creation and update timestamps.
After each promotion, a Cloud Run job selects that day's new and updated rows by these timestamps, and writes them to GCS as one ZIP file holding one or more Parquet files per table and a manifest.

The production database will be rebuilt from scratch with the new columns.
The first promotion on the rebuilt database will insert all existing data, so its export, a normal daily export, will hold all of it.
As of December 2026, this first export should still be a manageable size for a single download.
Consumers who wish to reconstruct the complete dataset apply every daily export in date order, starting with the first.
Existing data is not divided into exports by the days on which it was originally promoted.
After the first export, each day's export holds only the data promoted that day.
Resetting to a new full export at some later date is not considered for now, since it would not scale (see [Complete exports](#complete-exports)).

### What a daily export represents

The export covers the internal DIA tables.
It does not cover the SSO tables (see [SSO tables](#sso-tables)) or deleted records.
The APDB currently has no way to replicate deletes to the PPDB, and promotion never deletes rows from the internal DIA tables, so the export only ever writes new and updated rows.

A daily export holds the data published on a given day, meaning the rows that day's promotion created or updated.
It is a way to keep a copy of the PPDB up to date, not a scientific grouping of the data.
Its date is the UTC date of the promotion, and does not necessarily correspond to an observing night or any other astronomical concept.
A day's export can hold rows from observations made days earlier, and updated rows from much earlier.
Users who need data observed and recorded on a given night can instead query the TAP service by visit or the MJD TAI timestamps.
An export holds the current values of each row it includes, not every change made to it.
Values that a row held only briefly, such as before a second update on the same day, never appear in an export, just as they are no longer visible through TAP.

As of December 2026, promotion is scheduled at 22:30 UTC, which is early evening in Chile, before observing starts.
Therefore, each night's data normally lands in the next day's export.
Grouping the exports by observation time in UTC would instead split each night's data between two exports, since UTC midnight falls during the Chilean night.

(timestamp-columns)=
### Timestamp columns

Each internal DIA table gets two `TIMESTAMP` columns, `_created_at` and `_updated_at`, called the creation timestamp and the update timestamp below.
They are not shown in the public tables.
Unlike BigQuery change history, they are kept for as long as the row exists, so a particular day's export can still be made later, for example after a failure, though a late export may be missing some rows (see [Late exports](#late-exports)).

Promotion records its start time in UTC and passes it as a query parameter to every statement that writes rows, so every row from one promotion gets the same timestamp value.
An insert sets both `_created_at` and `_updated_at`, while an update sets only `_updated_at`.
A precision of seconds is enough, since promotion runs once a day and promotions never overlap.
The timestamps only tell when a set of rows was published, and are never used to compare individual rows, so finer precision such as microseconds is unneeded.

The update timestamp alone is enough to select each day's rows.
The creation timestamp records when each row was first published, and lets the export add a `_change_type` column marking each row as an insert or an update.
A row is an insert if its creation timestamp falls on the export date, and an update otherwise.
Consumers that upsert rows by primary key do not need this, but consumers that only append data can add the inserts directly and only match the updates against existing rows.
Upserts must use the full primary key from the PPDB schema.
For `DiaObject`, this is `diaObjectId` together with `validityStartMjdTai`, and upserting on `diaObjectId` alone would collapse an object's versions into one row.

A row can be inserted and then updated by the same promotion, for example a DiaObject version that is closed by a newer version from a later chunk.
Both writes get the same timestamp, so the export holds the row once, with its final values, as an insert.
That is correct for consumers, since it will be the first time they see the row.
This relies on promotion applying an update after the insert it changes.
It does, since chunks are promoted in ID order, and an update record always comes from a later chunk than the row it changes.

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
These are the promotion steps listed in the [System overview](#system-overview).
Changes made outside promotion, such as data corrections run by hand, are not expected or supported, and the design makes no provision for them.

[DM-57259](https://rubinobs.atlassian.net/browse/DM-57259), which changes promotion to write the internal tables in a single transaction, is likely to be implemented first.
It is not strictly required, but it would simplify the export, since the timestamp columns would not have to be carried through table swaps and copies.

(columns-and-diaobject-versions)=
### Columns and DiaObject versions

Each table is exported with the columns available to users in TAP, as listed in `TAP_SCHEMA`, plus `_created_at`, `_updated_at` and `_change_type`.
The export reads from the internal tables rather than the public ones.

`DiaObject` is exported with its full history, from the complete internal table, with every version and with `validityEndMjdTai`, which TAP does not show.
A version closed by a promotion then appears in that promotion's export as an updated row, next to the new version.
If only the current versions were exported, as the public table holds them, the changes could be difficult to process downstream.
A new version has a new primary key, since its `validityStartMjdTai` differs, so a consumer upserting by primary key would add it as a new row and keep the old version too.
Without `validityEndMjdTai`, nothing in the export would say that the old version had been closed.
The consumer would have to find and replace older versions by `diaObjectId` itself, and would lose the object's history.

(running-the-export)=
### Running the export

The export is a Cloud Run job, since some exports, such as the first one, may take longer than a Cloud Run function allows.
Since the export runs downstream of promotion, a failed export does not affect promotion.
It should not normally be run by hand, except to recover from a failure (see [Failures](#failures)).

Each export starts from the Pub/Sub message that promotion publishes after a successful promotion.
Pub/Sub cannot start a job directly, so the message would start it through another service, for example an Eventarc trigger that starts a Workflow, which runs the job.
The export takes its date from the message.
Each export covers one UTC date, the date of the promotion, and selects every row whose creation or update timestamp falls on that date.
This requires some changes to promotion, described in [Promotion considerations](#promotion-considerations).

For each internal DIA table, the job runs a query that selects that date's rows and adds the `_change_type` column, and writes the results as one or more Parquet files.
It then packages the files for all of the tables, with a manifest, into a single ZIP file in the export bucket.
The ZIP file only appears in the bucket once it is complete, so the download service never sees a partial export.
The layout of the ZIP file and its manifest are described in [File structure](#file-structure) and [Manifest](#manifest), and one way to produce them in [Technical implementation](#technical-implementation).

(promotion-considerations)=
### Promotion considerations

The Pub/Sub message that promotion publishes currently carries the time the promotion finished, to the second.
It should instead carry the promotion's start time, which is the timestamp written to the rows.
A promotion that runs across midnight UTC therefore belongs to the date on which it started.
This is a corner case, which should only happen if a failed promotion is rerun late in the day.

Each date has exactly one export, because the download service has to build an export's path from the date alone and may only serve one file per request.
Promotion should therefore succeed at most once per UTC date, so that a date such as `2026-12-04` identifies both a single promotion and a single export.

Promotion is scheduled once a day, and in production it should only be started by hand to rerun a promotion that failed.
Nothing currently prevents a second successful promotion on the same date, though, for example one started by mistake.
Several successful promotions on the same date cannot be handled sensibly within these requirements.
They cannot have separate exports, and folding a second promotion's rows into that date's export would not work either, since the first export may already have been downloaded, and consumers who have it would never get the second promotion's rows.

Promotion should instead be changed to reject any attempt after the first successful promotion on a date.
Chunks staged after that promotion stay staged, and are promoted and exported the next day.
This requires a record of each promotion run, which the PPDB does not keep today.
[DM-57260](https://rubinobs.atlassian.net/browse/DM-57260) adds a promotion log to the chunk tracking database, which promotion could check before it starts.

A failed promotion can be rerun on the same UTC day, but should not be rerun after that date has ended.
Its chunks are instead promoted by the next scheduled promotion, so that day simply has no promotion.

A failed promotion currently publishes no message, but promotion may be changed to publish one that reports the failure.
The export would then run only for a message that reports success.

No export is made for a date on which no data was promoted.
Promotion currently publishes no message when there are no chunks to promote, so no export runs.
If promotion is changed to publish a message in that case, the export should still write nothing.
Some dates will have no export in any case, such as a date whose failed promotion was not rerun, so consumers and the download service must already handle dates without one.
The download service would return an appropriate error, such as an HTTP 404 response, for a date with no export.
Whether a date had a successful promotion, and whether that promotion promoted any chunks, would be recorded in the promotion log.

(late-exports)=
### Late exports

Under normal operating conditions, each export is made shortly after its promotion, and late exports should not occur.
An export may still have to be made after its date in some circumstances:

- The export failed and could not be retried in time.
- The export file was lost or corrupted in storage.
- The export file was wrong or incomplete, for example because of a bug in the export.

An export made after its date may be missing some rows.
Each row keeps only the time of its latest change, so a row updated on one day and again on a later day no longer matches the earlier day.
A late export of the earlier day leaves that row out, unless the row was created that day.
Every row a late export does include has its current values.
Consumers still end up with the correct data, since the row is in the later day's export with its latest values.
Making a late export as soon as possible keeps the number of missing rows small, since fewer rows will have been updated again by then.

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
The new column appears in the daily exports from the next promotion onward, and the `schema_version` in the manifest marks the change.
Since the default value is part of the schema, consumers can fill it in on their own existing rows, and their copies stay consistent with the PPDB.

(file-structure)=
### File structure

Each export is a single ZIP file in the export bucket at `<YYYY-MM-DD>/export.zip`, where the folder is named for the UTC date of the promotion.
The file name is not final (see [Download service coordination](#download-service-coordination)).

```
<export bucket>/
  2026-12-02/
    export.zip
      DiaObject-part-000000.parquet
      DiaSource-part-000000.parquet
      DiaForcedSource-part-000000.parquet
      DiaForcedSource-part-000001.parquet
      manifest.json
```

The files are kept permanently in GCS, because reconstructing the complete dataset requires every daily export.

The data for each table is in one or more Parquet files, with the columns described in [Columns and DiaObject versions](#columns-and-diaobject-versions).
The files are named `<table_name>-part-<sequence>.parquet`, where the sequence is a six-digit, zero-padded number starting from `000000`.
A small table usually has a single file, but a large one may be split into several.
Common Parquet readers, such as `pyarrow`, `pandas`, Spark and DuckDB, can read a table's files together as one table.
Every export has at least one Parquet file for each of the tables, even when a table has no rows that day.
Consumers can then read every export the same way, without first checking which tables are present.
A file with no rows still carries the table's schema, and a missing file always means that the export is incomplete.
The Parquet compression codec is configurable, with Snappy as the default for the widest compatibility with readers.
The Parquet files are stored in the ZIP without further compression, since they are already compressed.

(manifest)=
### Manifest

Each export includes a manifest, `manifest.json`, as the last file in the ZIP.
It describes the export as a whole: the date it covers, the schema version, the promotion that produced it, and each Parquet file with its row count, size and checksum.
Consumers can use it to check that an export is complete and intact, and to notice schema changes, without opening the Parquet files.
For example:

```json
{
  "manifest_version": 1,
  "date": "2026-12-02",
  "schema_version": "9.0.0",
  "promotion_time": "2026-12-02T22:30:00+00:00",
  "exported_at": "2026-12-02T22:41:07+00:00",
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
- `date` gives the UTC date the export covers.
- `schema_version` identifies the PPDB schema version in `sdm_schemas`, so consumers know when the columns change.
- `promotion_time` holds the timestamp the promotion wrote to the rows it created or updated.
- `exported_at` records when the export was written.

The `files` list has one entry per Parquet file, with its name, table, row count, size in bytes and SHA-256 checksum.
Consumers can use the checksum to verify the integrity of each part after extracting it from the ZIP file.
Column lists are left out, since each Parquet file carries a self-descriptive schema that readers use in a schema-on-read approach.

(failures)=
### Failures

The export should recover gracefully from errors where possible.
Transient errors, such as a timeout or a temporary service outage, should be retried a reasonable number of times before the export gives up.
An export that still fails should be clearly logged, and has to be recovered by hand.

This requires a utility that reruns the export for a specific date.
The same utility is used to regenerate an export whose file was lost, corrupted or wrong (see [Late exports](#late-exports)).
An export triggered by promotion does nothing for a date that already has an export, so the utility must be told explicitly to replace one.

(technical-implementation)=
### Technical implementation

None of the approaches below has been tested yet, apart from how `EXPORT DATA` handles a query with no rows.

A typical approach would use the BigQuery `EXPORT DATA` statement, which writes a query's results to GCS as Parquet files.
Given a URI with a single `*` wildcard, it writes one or more files and fills in the wildcard with a 12-digit sequence number.
For a query with no rows, it still writes a single Parquet file with the query's schema and no rows, so every table gets at least one file.
For each table, the export would wrap the query shown in [Timestamp columns](#timestamp-columns):

```sql
EXPORT DATA OPTIONS (
  uri = 'gs://<bucket>/tmp/2026-12-04/DiaSource-part-*.parquet',
  format = 'PARQUET',
  compression = 'SNAPPY',
  overwrite = true
) AS
SELECT ...
```

The job would then copy the files into the ZIP, renaming them to the sequence numbers described in [File structure](#file-structure), and computing each one's checksum and size as it copies it.

`EXPORT DATA` has some drawbacks for this export, though:

1. Every file is written to GCS twice, once by BigQuery and again when it is copied into the ZIP.
2. The temporary files must be cleaned up, including after a failed export.
3. BigQuery decides how many files to write and how large they are, and the export cannot control either.

An alternative and possibly preferable approach is streaming each table's query results straight into the ZIP, while also streaming the ZIP to GCS as it is written.
An export that works this way can be written in Python with the Google Cloud client libraries, `pyarrow` and the standard `zipfile` module, and should use little memory whatever the size of the tables.

The job opens the ZIP on top of a streaming upload to the bucket, writes each table's data into it, and then adds the manifest as the last member:

```python
with (
    export_blob.open("wb", content_type="application/zip") as gcs_file,
    zipfile.ZipFile(gcs_file, "w", compression=zipfile.ZIP_STORED) as zip_file,
):
    for table in TABLES:
        manifest["files"].extend(write_table_data(zip_file, table, rows_per_file))
    zip_file.writestr("manifest.json", json.dumps(manifest, indent=2))
```

For each table, the job runs the query and reads its results as Arrow record batches through the BigQuery Storage Read API.
The table is split into parts of at most `rows_per_file` rows, a configurable setting.
A batch that would overfill the current part is sliced, and the rest of it starts the next part:

```python
def write_table_data(zip_file, table, rows_per_file):
    """Write a table's rows for the export date to one or more Parquet files
    in the ZIP, and return their manifest entries.
    """
    rows = bq_client.query(sql[table], job_config=job_config).result()
    entries = []
    part = Part(zip_file, table, schema[table], sequence=0)
    for batch in rows.to_arrow_iterable(bqstorage_client=read_client):
        while batch.num_rows > 0:
            if part.row_count == rows_per_file:
                entries.append(part.close())
                part = Part(zip_file, table, schema[table], sequence=len(entries))
            n = min(batch.num_rows, rows_per_file - part.row_count)
            part.write(batch.slice(0, n))
            batch = batch.slice(n)
    entries.append(part.close())
    return entries
```

The first part is opened before any rows are read, so a table with no rows gets a Parquet file with the schema but no rows.
Each part is a member of the ZIP, written with `pyarrow.parquet.ParquetWriter`:

```python
class Part:
    """One Parquet file of a table, written as a member of the ZIP."""

    def __init__(self, zip_file, table, schema, sequence):
        self.name = f"{table}-part-{sequence:06d}.parquet"
        self.table = table
        self.row_count = 0
        self.member = zip_file.open(self.name, "w", force_zip64=True)
        self.out = HashingWriter(self.member)
        self.writer = pq.ParquetWriter(self.out, schema, compression="snappy")

    def write(self, batch):
        self.writer.write_batch(batch)
        self.row_count += batch.num_rows

    def close(self):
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

## Open questions

(download-service-coordination)=
### Download service coordination

The ZIP file's name (`export.zip` above) is still open.
A name that includes the date, such as `ppdb-export-<YYYY-MM-DD>.zip`, would keep the name of each downloaded file unique, so a user who downloads several exports does not end up with many files called `export.zip`.
Alternatively, the stored name could stay fixed, and the download service could give each download a unique name, for example with a `Content-Disposition` header that includes the date.

(performance-concerns)=
### Performance concerns

The export's query filters on the dates of the creation and update timestamps, so each day it scans every row of each internal DIA table.
The cost of each export therefore grows with the size of the tables, not with the number of rows that changed that day.
The tables are clustered on their spatial `geo_point` column, which does not help this query.

Partitioning the tables by the date of `_updated_at` would let the query read only the matching partitions.
Updating a row's `_updated_at` would then move the row to a different partition, so promotion's updates would rewrite rows in older partitions.
Partitioning by date and clustering on other columns is a common pattern in BigQuery.
As long as `geo_point` stays the first clustering column, spatial queries through TAP should not be affected much, but this should be tested.
Whether to partition the tables has not been decided.

(sso-tables)=
### SSO tables

The SSO tables are not exported.
They are replaced with new copies every day, rather than changed row by row like the DIA tables, so they have no record of which rows were added or changed.
Working out the differences by comparing each new copy with the previous one would be infeasible, so the only option would be to export their complete contents every day.
That would not be a daily export of new and updated data, and is not considered for now.

(complete-exports)=
### Complete exports

To reconstruct the complete dataset, a user who starts using the exports long after the first one would have to download and apply every daily export since then.
This could mean hundreds of files across many dates, which could be a real burden.
A complete, one-time export of the PPDB as of a given date would avoid this.
Such an export is outside the scope of the design described here, and of the download service as currently described in [DMTN-353](https://dmtn-353.lsst.io/).

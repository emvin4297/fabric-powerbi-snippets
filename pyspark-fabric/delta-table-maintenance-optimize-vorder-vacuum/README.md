# Automated Delta Table Maintenance (OPTIMIZE, V-Order & VACUUM) in Microsoft Fabric

> **Kurzbeschreibung (DE):** Automatisierte Wartung von Delta-Tabellen in Microsoft Fabric Lakehouses mit OPTIMIZE, V-Order und sicherem VACUUM – inkl. informativem Dry-Run (OPTIMIZE-Empfehlung, VACUUM nur für Datendateien) und strukturiertem Metrik-Log für stabile Direct-Lake-Performance.

![Automated Delta table maintenance pipeline in Microsoft Fabric](./diagram.png)

## Problem

Frequent Lakehouse writes (micro-batches, MERGE/UPDATE/DELETE, appends) leave many small Parquet files and unreferenced snapshots behind. Direct Lake and Spark then scan more files than necessary, query latency grows, and OneLake storage accumulates stale data. Ad-hoc, table-by-table `OPTIMIZE` / `VACUUM` does not scale and is easy to run unsafely (for example with a retention window below seven days).

## Best-Practice Solution

This snippet is a single Fabric PySpark script that:

1. Discovers Delta tables in the attached Lakehouse through `spark.catalog`, skipping views and non-Delta tables.
2. Applies include/exclude filters and production-safe defaults (`dry_run=True`, `vacuum_retention_hours=168`).
3. Compacts files with `OPTIMIZE` and, when enabled, rewrites them with V-Order (`OPTIMIZE … VORDER`) so Direct Lake scans VertiPaq-aligned Parquet.
4. Cleans unreferenced files with `VACUUM … RETAIN <hours> HOURS` after the 168-hour safety check.
5. In dry-run, pre-checks each table with `DESCRIBE DETAIL` (file count, size, average file size, OPTIMIZE recommendation) and runs `VACUUM … DRY RUN` to count stale **data files** (not the OneLake `metadata` folder or other directories). `bytes_removed` is summed from Hadoop file sizes when that lookup works.
6. Writes one metrics row per table and action to a Spark DataFrame (`summary_df`) and prints a summary. Readable names go in `table_name`; planned SQL goes in `planned_command`; excluded VACUUM paths go in `vacuum_note`; `error_message` is reserved for real errors.

The script is intended to run after ingestion, not in the write path.

## Prerequisites

- A Microsoft Fabric workspace with a Lakehouse that contains Delta tables.
- A Fabric notebook **or** Spark job definition with that Lakehouse attached as the default.
- Spark compute that can run Delta Lake SQL (`OPTIMIZE`, `VACUUM`). Do not use the SQL analytics endpoint or Warehouse SQL editor.
- On schema-enabled Lakehouses, set `schema_name` (typically `dbo`) so `spark.catalog.listTables()` sees the intended schema and summary labels use `schema.table`.

## Configuration & Usage

Copy `delta_table_maintenance.py` into a Fabric notebook (or point a Spark job definition at the file). Adjust `CONFIG` at the bottom of the script before the first live run:

```python
CONFIG = MaintenanceConfig(
    dry_run=True,                       # keep True until the plan looks correct
    enable_vorder=True,                 # OPTIMIZE … VORDER
    vacuum_retention_hours=168,         # 7-day default
    schema_name=None,                   # e.g. "dbo"
    include_tables=(),                  # e.g. ("fact_sales", "dbo.dim_date")
    exclude_tables=(),                  # e.g. ("staging_tmp",)
    continue_on_error=True,
    allow_short_retention=False,        # refuse VACUUM below 168 hours unless True
    optimize_min_file_count=10,         # OPTIMIZE dry-run recommendation
    optimize_target_file_bytes=128*1024*1024,  # recommend when avg file size is below 128 MiB
    small_file_bytes=32*1024*1024,      # used in the recommendation reason
)
```

### Run in a Fabric notebook

1. Create a PySpark notebook and attach the target Lakehouse as the default Lakehouse.
2. Paste or import `delta_table_maintenance.py`.
3. Leave `dry_run=True` and run the notebook. Review the printed SQL, OPTIMIZE pre-check, VACUUM file counts, and the summary DataFrame (`summary_df`).
4. Set `dry_run=False` and run again during a quiet window after ingestion has finished.

### Schedule in a Fabric pipeline

1. Save the notebook (or Spark job definition) that contains this script.
2. Create a Data Pipeline and add a **Notebook** activity that points at that notebook. Attach the same Lakehouse.
3. Place the activity after the load/transform notebook so compaction runs on settled data.
4. Add a schedule (for example daily or weekly). Choose a window that does not overlap heavy writers.
5. Keep the first scheduled runs in dry-run mode, then switch `dry_run=False` once the include/exclude list, OPTIMIZE recommendations, and VACUUM volumes look correct.
6. Optionally add a **Refresh SQL analytics endpoint** activity after maintenance if Direct Lake semantic models should pick up layout changes immediately.

Pipeline parameters can override `MaintenanceConfig` fields (schema, include/exclude, `dry_run`) so the same notebook covers more than one Lakehouse.

## Operational Notes

### Readable table names

SQL commands still use the fully qualified Spark identifier. Prints and `summary_df.table_name` use a readable label: `bronze_clubs`, or `dbo.bronze_clubs` when `schema_name` is set. Catalog/lakehouse qualifiers are not shown.

### V-Order vs. write overhead

V-Order reorganizes Parquet (row groups, encoding, compression) for faster reads in Spark, SQL endpoints, and Direct Lake. The trade-off is extra CPU on write; Microsoft documents roughly 15% longer writes on average. This script applies V-Order during **maintenance** (`OPTIMIZE … VORDER`) so ingestion jobs can stay write-optimized. New Fabric workspaces default `spark.sql.parquet.vorder.default` to `false`; the script sets that session flag (and `spark.sql.parquet.vorder.enabled` on older runtimes) only for the maintenance job.

### 168-hour VACUUM safety

`VACUUM` permanently deletes unreferenced files older than the retention window. The Delta/Fabric default is **168 hours (7 days)**. Shorter retention breaks time travel and can delete files that concurrent readers or writers still need. The script raises an error when `vacuum_retention_hours < 168` unless `allow_short_retention=True`. Only then does it disable `spark.databricks.delta.retentionDurationCheck.enabled`. Do not shorten retention without an explicit time-travel and concurrency review.

### Dry-run mode

`dry_run=True` (the default) does not compact or delete data.

- **OPTIMIZE** is not executed. The script reads `DESCRIBE DETAIL` (`numFiles`, `sizeInBytes`, average file size) and sets `recommended` / `recommend_reason` when there are many files and the average size is below `optimize_target_file_bytes`. Exact small-file counts are included only when Detail already provides them — the pre-check does not list files in OneLake.
- **VACUUM** runs `VACUUM … DRY RUN` and counts **data files** only. The table root, `_delta_log` paths, and directory entries (checked with Hadoop `isFile`, with a path-based fallback) are excluded. On Fabric, DRY RUN can list the OneLake/Iceberg `metadata` folder as a single path even when no data files would be deleted — review `vacuum_note` (count and an example path) before a live run. `bytes_removed` is the Hadoop file-size sum for counted files, or null with a note if that lookup fails.
- Planned SQL is stored in `planned_command`. `error_message` stays empty unless a command actually failed.
- The printed summary shows every row (or says how many were hidden) instead of Spark’s default 20-row cap.

Use dry-run to validate table discovery, filters, OPTIMIZE recommendations, and expected VACUUM volume before a live run.

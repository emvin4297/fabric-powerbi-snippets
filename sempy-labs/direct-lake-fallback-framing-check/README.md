# Direct Lake Fallback & Framing Check with Semantic Link Labs

> **Kurzbeschreibung (DE):** Read-only Health-Check für Direct-Lake-Semantikmodelle mit Semantic Link Labs: Fallback-Risiko (DirectLakeBehavior und Fallback-Reason je Tabelle), Guardrail-Auslastung gegenüber dem Kapazitäts-SKU und Framing-Status (letzter Refresh vs. letzter Delta-Commit).

![Direct Lake fallback and framing health check in Microsoft Fabric](./diagram.png)

## Problem

Direct Lake queries stay fast only while they stay on OneLake Parquet. Three silent conditions push a model toward slower DirectQuery fallback or stale results:

1. **Fallback policy and reasons.** `DirectLakeBehavior` may allow Automatic fallback, and individual tables can already be unframed, backed by a lakehouse view, or blocked by RLS/OLS.
2. **SKU guardrails.** Tables that approach the capacity limits for rows, Parquet files, or row groups (or a model that approaches the on-disk size limit) will fall back or fail to frame.
3. **Stale framing after ETL.** Direct Lake queries see the Delta table as of the last successful frame/refresh, not necessarily the latest commit. After a load, reports can look current while they still serve yesterday’s snapshot.

Checking this by hand in each workspace does not scale.

## Best-Practice Solution

This snippet is a single Fabric Python notebook script that:

1. Discovers semantic models in one or more workspaces and keeps only models whose partitions are in Direct Lake mode (`sempy_labs.tom.connect_semantic_model`, read-only).
2. Reads `DirectLakeBehavior` (Automatic / DirectLakeOnly / DirectQueryOnly) and calls `sempy_labs.directlake.check_fallback_reason` for the per-table DirectQuery fallback reason.
3. Resolves the workspace SKU with `get_sku_size`, maps trial and Power BI aliases (for example `FTL64` → `F64`, `FT1`/`Trial` → `F64`, `P1` → `F64`) onto the Fabric F-SKU used by `get_directlake_guardrails_for_sku`, then measures rows, Parquet files, row groups, and table size. It tries `get_lakehouse_tables(extended=True, count_rows=True)` first; on failure it lists tables without extended stats and reads Delta metadata via Spark (`DeltaTable.detail` / `DESCRIBE HISTORY`) on the table’s OneLake abfss path. Usage is reported as a percentage with status **OK** / **WARN** (≥ 70%) / **CRITICAL** (≥ 90%) — thresholds are configurable.
4. Compares each table’s last refresh/reframe time (`partition.RefreshedTime` / `model.LastProcessed`) with the latest Delta commit timestamp. Framing does **not** depend on `get_lakehouse_tables`: it uses Spark `DESCRIBE HISTORY` / `DeltaTable.history(1)` on the table’s OneLake path `abfss://<workspaceId>@onelake.dfs.fabric.microsoft.com/<lakehouseId>/Tables/<name>`. Flags **STALE** or **NOT_FRAMED**.
5. Returns one tidy pandas DataFrame (one row per model and table), including a `note` column when a value is NULL/UNKNOWN, and prints a short summary. Optionally appends the result to a Lakehouse Delta table for monitoring.

The script does not refresh, reframe, or otherwise change semantic models.

## Prerequisites

- A Microsoft Fabric workspace on a Fabric capacity that hosts at least one Direct Lake semantic model.
- A Fabric **Python** notebook (Spark optional; Spark is used when present to read Delta history). Attach the **source lakehouse** as the notebook default lakehouse so OneLake abfss reads (`DESCRIBE HISTORY` / `DeltaTable.forPath`) are authenticated; attach any lakehouse if you only want to write the result table.
- `%pip install semantic-link-labs lxml --q` in a notebook cell before the script. Semantic Link (`sempy`) is already available in Fabric notebooks. `lxml` is required for SKU guardrail lookup (`pd.read_html` inside `get_direct_lake_guardrails`).
- Permission to **read** the target workspaces, semantic models, and source Lakehouses (Member/Contributor, or equivalent XMLA read plus OneLake read). Listing models uses REST (`mode="rest"`) so XMLA ReadWrite is not required for discovery. TOM connections are opened with `readonly=True`.
- Capacity visibility so `get_sku_size` can resolve the SKU. Fabric trial capacities report `FTL64` (F64-equivalent) or similar `FTL<n>` values; the script maps those (and `FT1`/`Trial`, `P1`–`P5`, `A`/`EM` where applicable) to the F-SKU row in the guardrail table.

## Configuration & Usage

Copy `direct_lake_fallback_framing_check.py` into a Fabric notebook (after the `%pip` cell). Adjust `CONFIG` at the top of the script:

```python
CONFIG = CheckConfig(
    workspaces=(),                 # empty = notebook workspace; e.g. ("WS A", "WS B")
    include_models=(),             # e.g. ("Sales DL",)
    exclude_models=(),             # e.g. ("Sandbox",)
    skip_default_semantic_models=False,
    warn_pct=70.0,
    critical_pct=90.0,
    continue_on_error=True,        # one failing model does not stop the run
    write_output=False,            # True writes the DataFrame only; models stay untouched
    output_workspace=None,
    output_lakehouse=None,         # defaults to the attached lakehouse
    output_table="direct_lake_health",
    output_write_mode="append",
)
```

### Run in a Fabric notebook

1. Create a Python notebook in a workspace that can see the Direct Lake models. Attach the source lakehouse as the default lakehouse so framing can compare against the latest Delta commit.
2. In the first cell run `%pip install semantic-link-labs lxml --q`, then restart the kernel if prompted.
3. Paste or import `direct_lake_fallback_framing_check.py`.
4. Set `workspaces` (and optional model filters / thresholds). Keep `write_output=False` for the first run.
5. Run the notebook. Review `report_df` and the printed summary (fallback risk, WARN/CRITICAL guardrails, stale framing, not evaluated).
6. If you want a monitoring table, attach a Lakehouse, set `write_output=True`, and run again.

### Schedule in a Fabric pipeline

1. Save the notebook that contains this script.
2. Create a Data Pipeline and add a **Notebook** activity that points at that notebook.
3. Place it after Lakehouse ETL so framing drift is measured against settled Delta commits.
4. Add a daily or post-load schedule. Keep `continue_on_error=True` so one broken model does not fail the activity unless you want a hard stop.
5. Optionally set `write_output=True` so each run appends to `direct_lake_health` (or your table name). Downstream reports can then trend guardrail % and stale-framing flags.

Pipeline parameters can override `CheckConfig` fields (workspace list, thresholds, output table) so the same notebook covers more than one environment.

## Output columns

| Column | Meaning |
| --- | --- |
| `workspace_name`, `workspace_id` | Workspace that hosts the semantic model. |
| `model_name`, `model_id` | Direct Lake semantic model. |
| `sku` | Fabric capacity SKU from `get_sku_size` (trial SKUs such as `FTL64` are kept as reported; guardrails are looked up via the mapped F-SKU). |
| `direct_lake_behavior` | Model setting: Automatic, DirectLakeOnly, or DirectQueryOnly. |
| `table_name` | Table in the semantic model. |
| `partition_mode` | Partition mode (DirectLake, Import, DirectQuery, …). |
| `source_type`, `source_workspace`, `source_item` | Direct Lake source (typically a Lakehouse) from `get_direct_lake_sources`. |
| `source_schema`, `source_table` | Entity mapping on the Direct Lake partition. |
| `uses_sql_endpoint` | Whether the model connects via the SQL analytics endpoint (fallback is possible) or Direct Lake on OneLake. |
| `fallback_reason_id`, `fallback_reason` | Values from `check_fallback_reason` (0 = no fallback reason). |
| `row_count`, `parquet_files`, `row_groups`, `table_size_bytes` | Current Lakehouse Delta stats. |
| `model_size_bytes` | Semantic model size from `get_semantic_model_size`. |
| `*_limit`, `*_usage_pct` | SKU guardrail and percent used (rows, files, row groups, model size). |
| `guardrail_status` | `OK` / `WARN` / `CRITICAL` / `UNKNOWN` / `N/A` / `ERROR` from the worst table or model-size percentage. |
| `last_reframe_utc` | Last partition refresh or model `LastProcessed` time. |
| `delta_last_commit_utc` | Latest Delta commit timestamp of the source table. |
| `framing_status` | `CURRENT`, `STALE`, `NOT_FRAMED`, `UNKNOWN`, `N/A`, or `ERROR`. |
| `error_message` | Filled when a workspace or model fails; other models still complete. |
| `note` | Why a value is NULL/UNKNOWN (missing SKU row, lakehouse stats error, Delta history not readable, row groups not in the Delta log, …). |
| `checked_at_utc` | Run timestamp (UTC). |

## Operational notes

### DirectLakeBehavior vs. fallback reason

`DirectLakeOnly` disables DirectQuery fallback (queries fail instead of slowing down). `Automatic` (the Direct Lake on SQL default) can hide a guardrail or framing problem as a silent DirectQuery. Direct Lake on OneLake does not fall back; `uses_sql_endpoint=False` is the healthier pattern for new models. `check_fallback_reason` reads `$SYSTEM.TMSCHEMA_DELTA_TABLE_METADATA_STORAGES` and does **not** itself test row-group or row-count guardrails — that is why this script also measures Lakehouse stats against `get_directlake_guardrails_for_sku`.

### Guardrail percentages

Limits come from Microsoft’s published Direct Lake capacity table (via Semantic Link Labs). Trial SKUs (`FTL64`, `FT1`) and Power BI `P`/`A`/`EM` aliases are mapped onto the matching Fabric F-SKU before lookup (logged as `Capacity SKU: FTL64 (guardrails from F64)`). **WARN** and **CRITICAL** are planning thresholds (70% / 90% by default), not the platform’s hard fallback point. Hard fallback or failed framing happens when a limit is exceeded (100%). Compact Delta tables (`OPTIMIZE` / V-Order) to reduce files and row groups before scaling the capacity.

### Framing freshness

A table is **STALE** when the latest Delta commit is newer than the last successful frame/refresh. It is **NOT_FRAMED** when the fallback reason is “This table is not framed”. The latest commit is read from the table’s OneLake abfss path, so framing still works when `get_lakehouse_tables` fails. Automatic “keep Direct Lake data up to date” usually reframes after commits; if that setting is off, or a load finished after the last frame, reports can lag. This script never triggers a refresh.

### Limitations

- Warehouse, mirrored, or SQL-endpoint-only sources may not expose Lakehouse Delta stats or history; guardrail and framing columns then stay empty (`UNKNOWN`) and `note` explains why.
- `get_lakehouse_tables(extended=True)` looks up the raw capacity SKU internally. On Fabric trial SKUs such as `FTL64` that call can fail with `single positional indexer is out-of-bounds`; the script retries without extended stats and fills files/size/commit from Delta metadata instead. Row groups are often NULL because they are not stored in the Delta log (parquet footers would be required).
- Without `lxml`, SKU guardrail HTML lookup fails. Without Spark or an attached lakehouse, abfss Delta history may not be readable. The summary reports `Not evaluated` with a context-aware hint (install lxml and/or attach a lakehouse only when that is actually the cause).
- `get_lakehouse_tables(..., count_rows=True)` can take several minutes on large Lakehouses because it opens Parquet footers and counts rows. The Spark fallback prefers Delta log metadata and does not full-scan tables.
- SKU lookup needs permission to read the workspace capacity. Unrecognized SKUs still produce `UNKNOWN` with a `note` such as `no guardrail row for SKU X`.
- Timestamps are compared in UTC. Clock skew or timezone-naive Delta metadata can produce a false **STALE** flag; confirm with the fallback reason and Delta history before acting.
- Default (automatically generated) lakehouse semantic models are included unless `skip_default_semantic_models=True`.

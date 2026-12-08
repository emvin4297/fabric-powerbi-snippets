# VertiPaq Memory Analysis Across Multiple Semantic Models with Semantic Link Labs

> **Kurzbeschreibung (DE):** Read-only VertiPaq-Speicheranalyse über alle Semantikmodelle eines oder mehrerer Workspaces mit Semantic Link Labs: konsolidierte Spalten- und Modellgrößen, Kardinalität und regelbasierte Sparhinweise. Direct-Lake-Ergebnisse spiegeln nur resident (eingelagerte) Spalten wider.

![VertiPaq memory analysis across multiple semantic models in Microsoft Fabric](./diagram.png)

## Problem

Teams typically run VertiPaq Analyzer on one semantic model at a time. That hides the estate-wide picture: which columns across every model in a workspace (or several workspaces) consume the most memory, which have very high cardinality, and where the cheapest savings are. High-cardinality text keys, oversized DateTime columns, large dictionaries, hidden columns that may no longer be needed, and materialized calculated columns are easy to miss when each model is reviewed in isolation.

## Best-Practice Solution

This snippet is a single Fabric Python notebook script that:

1. Discovers semantic models in one or more workspaces (`sempy.fabric.list_datasets` via REST so listing stays read-only) and applies optional include/exclude name filters.
2. For each model, runs Semantic Link Labs **VertiPaq Analyzer** in read-only mode (`sempy_labs.vertipaq_analyzer` with `export=None`, never `'table'` or `'zip'`, and `visualize=False` when the installed build supports it). One failing model (permissions, XMLA, unsupported) is logged and skipped.
3. Collects column- and table-level statistics from the returned dictionary of DataFrames (`Model Summary`, `Tables`, `Partitions`, `Columns`, `Relationships`, `Hierarchies`) and normalises column names defensively so older semantic-link-labs builds still work.
4. Enriches rows with a **read-only** TOM pass (`sempy_labs.tom.connect_semantic_model(..., readonly=True)`) for Hidden and for whether a column is used in a relationship or hierarchy — extras the VertiPaq Columns frame does not include.
5. Consolidates one tidy pandas DataFrame: workspace, model, storage mode (Import / Direct Lake / DirectQuery / mixed), table, column, data type, cardinality, total / dictionary / data / hierarchy size, % of table, % of model.
6. Flags savings with transparent, rule-based hints (high-cardinality key/GUID-like text, DateTime precision, large dictionary share, large hidden columns that are not used in relationships or hierarchies — marked only as a **candidate to review**, never as proven unused — and large calculated columns). Each hint has a short recommendation.
7. Prints (a) a model size overview ranked across all models, (b) the top-N columns across all models with hints. Optionally writes the tidy column DataFrame to a Lakehouse Delta table only when `SAVE_TO_LAKEHOUSE` is set to `True` (default **off**).

The script does not refresh, reframe, export VertiPaq tables, or otherwise change semantic models.

**Direct Lake:** only resident (paged-in) columns report memory. Results reflect current residency, not the full potential size of every column.

## Prerequisites

- A Microsoft Fabric workspace on a Fabric capacity that hosts at least one semantic model (Import, Direct Lake, DirectQuery, Dual, or mixed).
- A Fabric **Python** notebook. Attach a Lakehouse only if you want to persist the result table (`SAVE_TO_LAKEHOUSE = True`).
- `%pip install semantic-link-labs --q` in a notebook cell before the script. Semantic Link (`sempy`) is already available in Fabric notebooks.
- Permission to **read** the target workspaces and semantic models (Member/Contributor, or equivalent). Listing models uses REST (`mode="rest"`) so XMLA ReadWrite is not required for discovery.
- **XMLA read** (Build permission on the dataset, or workspace Member) so VertiPaq Analyzer can query TOM and VertiPaq DMVs. TOM connections are opened with `readonly=True`. This script never requires XMLA ReadWrite.
- Capacity and XMLA endpoint enabled on the workspace (the same requirement as running VertiPaq Analyzer on a single model).

## Configuration & Usage

Copy `vertipaq_multi_model_memory_analysis.py` into a Fabric notebook (after the `%pip` cell). Adjust `CONFIG` at the top of the script:

```python
SAVE_TO_LAKEHOUSE = False  # keep False for a read-only run

CONFIG = AnalysisConfig(
    workspaces=(),                 # empty = notebook workspace; e.g. ("WS A", "WS B")
    include_models=(),             # e.g. ("Sales",)
    exclude_models=(),             # e.g. ("Sandbox",)
    skip_default_semantic_models=False,
    top_n=50,
    cardinality_threshold=1_000_000,
    min_model_share_pct=1.0,       # size-based hints: column ≥ 1% of model
    dictionary_share_pct=40.0,     # dictionary ≥ 40% of column size
    datetime_cardinality_ratio=0.50,
    datetime_min_cardinality=10_000,
    continue_on_error=True,        # one failing model does not stop the run
    read_stats_from_data=False,    # True runs extra DAX/Spark distinct counts
    save_to_lakehouse=SAVE_TO_LAKEHOUSE,
    output_workspace=None,
    output_lakehouse=None,         # defaults to the attached lakehouse
    output_table="vertipaq_column_memory",
    output_write_mode="append",
)
```

### Run in a Fabric notebook

1. Create a Python notebook in a workspace that can see the target semantic models.
2. In the first cell run `%pip install semantic-link-labs --q`, then restart the kernel if prompted.
3. Paste or import `vertipaq_multi_model_memory_analysis.py`.
4. Set `workspaces` (and optional model filters / thresholds). Keep `SAVE_TO_LAKEHOUSE = False` for the first run.
5. Run the notebook. Review `model_overview_df` (ranked model sizes), `top_columns_df` (top-N columns with hints), and the full tidy `column_df`.
6. If you want a monitoring table, attach a Lakehouse, set `SAVE_TO_LAKEHOUSE = True`, and run again.

### Schedule in a Fabric pipeline

1. Save the notebook that contains this script.
2. Create a Data Pipeline and add a **Notebook** activity that points at that notebook.
3. Add a daily or weekly schedule. Keep `continue_on_error=True` so one broken model does not fail the activity unless you want a hard stop.
4. Optionally set `SAVE_TO_LAKEHOUSE = True` so each run appends to `vertipaq_column_memory` (or your table name). Downstream reports can then trend model size and the largest columns.

Pipeline parameters can override `AnalysisConfig` fields (workspace list, thresholds, output table) so the same notebook covers more than one environment.

## Output columns

The script returns three pandas DataFrames.

### `column_df` (one row per column)

| Column | Meaning |
| --- | --- |
| `workspace_name`, `workspace_id` | Workspace that hosts the semantic model. |
| `model_name`, `model_id` | Semantic model. |
| `storage_mode` | Derived from VertiPaq partitions: Import, Direct Lake, DirectQuery, Dual, or Mixed (…). |
| `table_name`, `column_name` | Table and column (RowNumber helper columns are excluded). |
| `column_type` | VertiPaq column type (Data, Calculated, …). |
| `data_type` | VertiPaq data type (String, Int64, DateTime, …). |
| `cardinality` | Distinct values from VertiPaq Analyzer (`Cardinality` / Column Cardinality). |
| `total_size_bytes` | Data + dictionary + hierarchy size (bytes). Direct Lake: resident columns only. |
| `dictionary_size_bytes`, `data_size_bytes`, `hierarchy_size_bytes` | VertiPaq size breakdown (bytes). |
| `pct_of_table`, `pct_of_model` | Column size relative to the table (`% Table`) and the model (`% DB`). |
| `encoding` | Encoding hint from VertiPaq Analyzer when present. |
| `is_resident` | Direct Lake residency (`Is Resident`). Import columns are typically resident. |
| `is_hidden` | TOM `IsHidden` (read-only). |
| `used_in_relationship`, `used_in_hierarchy` | Whether the column is used in a relationship or a hierarchy level. |
| `table_row_count` | Row count of the parent table (from the VertiPaq Tables frame). |
| `dictionary_share_pct` | Dictionary size as a percent of the column’s total size. |
| `hint_codes` | Semicolon-separated codes (see below), or empty. |
| `recommendation` | Short rule-based recommendation for those codes. |
| `note` | Direct Lake residency note, or a failure message. |
| `error_message` | Filled when a workspace or model fails; other models still complete. |
| `checked_at_utc` | Run timestamp (UTC). |

### `model_overview_df` (one row per model)

Ranked by `total_size_bytes` descending: workspace, model, storage mode, total size, table/column counts, how many columns received a hint, and any error.

### `top_columns_df`

The top `top_n` rows of `column_df` by `total_size_bytes` (successful columns only), including hints.

### Hint codes

| Code | When it fires | Recommendation (summary) |
| --- | --- | --- |
| `HIGH_CARDINALITY_TEXT_KEY` | Text/String column, cardinality ≥ `cardinality_threshold`, name looks like a GUID/UUID/Id/Key | Prefer an integer surrogate key, or keep the identifier out of VertiPaq if it is only a unique key. |
| `DATETIME_PRECISION` | DateTime/Date/Time column with high cardinality (absolute threshold or ≥ `datetime_cardinality_ratio` of table rows) | Store Date only if time is unused, or split/round Date and Time. |
| `LARGE_DICTIONARY` | Text column, size ≥ `min_model_share_pct` of the model, dictionary ≥ `dictionary_share_pct` of the column, high cardinality | Group, encode numerically, or do not load the raw text. |
| `HIDDEN_CANDIDATE_REVIEW` | Hidden, large (≥ `min_model_share_pct`), **not** used in relationships or hierarchies | **Candidate to review only** — confirm it is not used by measures or reports. This script never claims the column is unused. |
| `LARGE_CALCULATED_COLUMN` | Calculated column, size ≥ `min_model_share_pct` of the model | Prefer a measure or compute the value in the Lakehouse/ETL. |

## Operational notes

### Read-only VertiPaq Analyzer

`vertipaq_analyzer` is called with `export=None` and, on semantic-link-labs 0.19.x, `visualize=False` so a multi-model loop does not render the HTML widget once per model. `read_stats_from_data=False` (the default) uses VertiPaq DMV cardinality and does **not** run DAX `DISTINCTCOUNT` or Spark distinct counts. Setting it to `True` can page Direct Lake columns into memory; leave it off unless you explicitly want that extra statistic.

Column names are matched without spaces/underscores/case (`Total Size` vs `TotalSize`, `% DB` vs `% Model`) because the returned structure is stable in 0.19.0 but extras such as `Source Column` differ across builds.

### Direct Lake residency

Direct Lake only reports memory for columns that are currently **resident** (paged in). A cold column can show zero size even if it would be large after a query. The script copies `Is Resident` onto each row and adds a note on Direct Lake models. Do not treat a non-resident zero as a savings opportunity.

This snippet does **not** check DirectQuery fallback, SKU guardrails, or framing freshness. Use the Direct Lake Fallback & Framing Check snippet for that.

### Hidden columns and “unused”

Hidden + not in relationships + not in hierarchies is **not** proof that a column is unused. Measures, calculation groups, field parameters, and report visuals can still reference it. The hint is only a candidate to review.

### Limitations

- XMLA must be reachable. Models in workspaces without an XMLA endpoint, or that the identity cannot Build/read, are skipped with `error_message` set.
- Default (automatically generated) lakehouse semantic models are included unless `skip_default_semantic_models=True`.
- Composite models are reported as `Mixed (…)` from partition modes.
- Cardinality for Direct Lake follows VertiPaq Analyzer: DMV/TOM stats unless `read_stats_from_data=True`.
- Older semantic-link-labs builds (before `visualize=False`) will still display the VertiPaq HTML widget once per model; the returned DataFrames are still collected.
- `SAVE_TO_LAKEHOUSE=True` requires an attached Lakehouse (or explicit `output_lakehouse` / `output_workspace`). Semantic models remain untouched.

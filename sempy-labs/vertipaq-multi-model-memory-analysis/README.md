# VertiPaq Memory Analysis Across Multiple Semantic Models with Semantic Link Labs

> **Kurzbeschreibung (DE):** Read-only VertiPaq-Speicheranalyse über alle Semantikmodelle eines oder mehrerer Workspaces mit Semantic Link Labs: konsolidierte Spalten- und Modellgrößen, Kardinalität und regelbasierte Sparhinweise. Direct-Lake-Speicher und -Größe folgen der aktuellen Residency. Kardinalität ist bei Direct Lake standardmäßig oft unbekannt; `read_stats_from_data=True` berechnet Distinct Counts (kann Spalten einlagern).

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
6. Fills cardinality from a **read-only** storage-table DMV when VertiPaq Analyzer leaves it at 0 (`INFO.STORAGETABLECOLUMNS` / `$SYSTEM.DISCOVER_STORAGE_TABLE_COLUMNS` plus H$ `ROWS_COUNT - 3` from `$SYSTEM.DISCOVER_STORAGE_TABLES`). That path does not page Direct Lake columns in. Unknown cardinality is stored as NaN (never 0) and cardinality-dependent hints are skipped with a note.
7. Flags savings with transparent, rule-based hints (high-cardinality key/GUID-like text, DateTime precision, large dictionary share, large hidden columns that are not used in relationships or hierarchies — marked only as a **candidate to review**, never as proven unused — and large calculated columns). Each hint has a short recommendation.
8. Prints (a) a model size overview ranked across all models (with a `size_source` column), (b) the top-N columns across all models with hints. Optionally writes the tidy column DataFrame to a Lakehouse Delta table only when `SAVE_TO_LAKEHOUSE` is set to `True` (default **off**).

The script does not refresh, reframe, export VertiPaq tables, or otherwise change semantic models.

**Direct Lake:** only resident (paged-in) columns report memory. Results reflect current residency, not the full potential size of every column. **Model size can differ a lot between runs** (for example a few hundred KB when the model is cold versus tens of MB after columns have been paged in). Compare `size_source` and treat a single run as a snapshot of current residency.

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
    read_stats_from_data=False,    # True = DISTINCTCOUNT (pages Direct Lake in; run off-peak)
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
| `cardinality` | Distinct values when known. **NaN** (NULL) when unknown — never a sentinel 0. With the default `read_stats_from_data=False`, Direct Lake is usually unknown (see [Cardinality and Direct Lake (opt-in)](#cardinality-and-direct-lake-opt-in)). |
| `total_size_bytes` | Data + dictionary + hierarchy size (bytes). Direct Lake: resident columns only. |
| `size_source` | Same label as the model overview: where `total_size_bytes` for **the model** came from (`model_summary`, `tables_total_size`, `columns_total_size`, or `get_semantic_model_size`). Copied onto each column row so the top-N table shows it. |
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
| `note` | Row-specific facts only: unknown cardinality, or a Direct Lake data column that is genuinely not resident (zero size). The generic Direct Lake residency warning lives on the model overview, not every row. |
| `error_message` | Filled when a workspace or model fails; other models still complete. |
| `checked_at_utc` | Run timestamp (UTC). |

### `model_overview_df` (one row per model)

Ranked by `total_size_bytes` descending: workspace, model, storage mode, total size, **`size_source`**, table/column counts, how many columns received a hint, the model-level Direct Lake residency `note` when applicable, and any error.

`size_source` is one of:

| Value | Meaning |
| --- | --- |
| `model_summary` | VertiPaq Analyzer **Model Summary** `Total Size` (sum of table data + dictionary + hierarchy + relationship + user-hierarchy sizes). Preferred when it is greater than 0. |
| `tables_total_size` | Sum of the **Tables** frame `Total Size` (same ingredients as Model Summary) when the summary cell is missing or 0. |
| `columns_total_size` | Sum of **Columns** `Total Size` (data + dictionary + hierarchy only; excludes relationship and user-hierarchy structures). |
| `get_semantic_model_size` | Semantic Link Labs fallback: `SUM` of `INFO.STORAGETABLECOLUMNSEGMENTS()[USED_SIZE]` plus BASIC_DATA `DICTIONARY_SIZE`. |

Column `% of model` is always recalculated against this same `total_size_bytes` so the overview and the column percentages stay consistent.

### `top_columns_df`

The top `top_n` rows of `column_df` by `total_size_bytes` (successful columns only), including hints and `size_source`.

### Hint codes

| Code | When it fires | Recommendation (summary) |
| --- | --- | --- |
| `HIGH_CARDINALITY_TEXT_KEY` | Text/String column, **known** cardinality ≥ `cardinality_threshold`, name looks like a GUID/UUID/Id/Key. Skipped when cardinality is NaN. | Prefer an integer surrogate key, or keep the identifier out of VertiPaq if it is only a unique key. |
| `DATETIME_PRECISION` | DateTime/Date/Time column with **known** high cardinality (absolute threshold or ≥ `datetime_cardinality_ratio` of table rows). Skipped when cardinality is NaN. | Store Date only if time is unused, or split/round Date and Time. |
| `LARGE_DICTIONARY` | Text column, size ≥ `min_model_share_pct` of the model, dictionary ≥ `dictionary_share_pct` of the column, **known** high cardinality. Skipped when cardinality is NaN. | Group, encode numerically, or do not load the raw text. |
| `HIDDEN_CANDIDATE_REVIEW` | Hidden, large (≥ `min_model_share_pct`), **not** used in relationships or hierarchies | **Candidate to review only** — confirm it is not used by measures or reports. This script never claims the column is unused. |
| `LARGE_CALCULATED_COLUMN` | Calculated column, size ≥ `min_model_share_pct` of the model | Prefer a measure or compute the value in the Lakehouse/ETL. |

## Operational notes

### Read-only VertiPaq Analyzer

`vertipaq_analyzer` is called with `export=None` and, on semantic-link-labs 0.19.x, `visualize=False` so a multi-model loop does not render the HTML widget once per model.

`read_stats_from_data` stays **False** by default. See [Cardinality and Direct Lake (opt-in)](#cardinality-and-direct-lake-opt-in). Analyzer `Cardinality` 0 is treated as unknown (NaN). A read-only H$ storage-table DMV may fill a few columns; it does not page Direct Lake columns in.

Column names are matched without spaces/underscores/case (`Total Size` vs `TotalSize`, `% DB` vs `% Model`) because the returned structure is stable in 0.19.0 but extras such as `Source Column` differ across builds.

### Cardinality and Direct Lake (opt-in)

Keep `read_stats_from_data=False` for the usual, cheap run. Cardinality then comes only from VertiPaq **storage metadata** (analyzer `Column Cardinality`, plus `$SYSTEM.DISCOVER_STORAGE_TABLES` H$ `ROWS_COUNT - 3` / `INFO.STORAGETABLECOLUMNS()`). For Direct Lake that metadata is often empty, so **most columns stay unknown (NaN/NULL)** and cardinality, key, and datetime hints practically never fire. Hidden-candidate and large-calculated-column hints do not need cardinality and still can fire.

Set `read_stats_from_data=True` when you need real distinct counts and those hints:

- **Import:** DAX `DISTINCTCOUNT` on each column.
- **Direct Lake:** Spark/SQL distinct counts on the lakehouse/warehouse.
- The run **takes longer**, **may page Direct Lake columns into memory**, and should be scheduled **off-peak**. On a single mixed Direct Lake / Import model in testing it took roughly **3×** as long as the default (about 110 s vs 32 s). Runtime scales with the number of models and columns — use `include_models` to limit the set, or run off-peak.
- Models are still not refreshed, exported, or written.

The printed summary and each unknown row’s `note` point at this opt-in.

### Direct Lake residency

Direct Lake only reports memory for columns that are currently **resident** (paged in). A cold column can show zero size even if it would be large after a query. The generic residency warning is emitted **once** on the model overview (`note`) and in the printed summary. A row-level not-resident note is only added for columns of **Direct Lake data tables** (the table’s partition mode is Direct Lake) that report zero size and `Is Resident = False`. Calculation groups, calculated tables, field parameters, and Import tables in mixed models are not flagged — even if `Is Resident` is False — and a non-zero VertiPaq size never gets that note. Do not treat a non-resident zero as a savings opportunity.

The **model size** is the same snapshot. A VertiPaq Analyzer run on a cold mixed Direct Lake / Import model may show a few hundred KB; after columns (and their dictionaries) have been paged in, the same model can show tens of MB. Both figures can be correct for the residency at that moment. Use `size_source` to see whether the number came from Model Summary, the column-size sum, or `get_semantic_model_size`, and do not treat two runs as a regression without checking residency.

This snippet does **not** check DirectQuery fallback, SKU guardrails, or framing freshness. Use the Direct Lake Fallback & Framing Check snippet for that.

### Hidden columns and “unused”

Hidden + not in relationships + not in hierarchies is **not** proof that a column is unused. Measures, calculation groups, field parameters, and report visuals can still reference it. The hint is only a candidate to review.

### Limitations

- XMLA must be reachable. Models in workspaces without an XMLA endpoint, or that the identity cannot Build/read, are skipped with `error_message` set.
- Default (automatically generated) lakehouse semantic models are included unless `skip_default_semantic_models=True`.
- Composite models are reported as `Mixed (…)` from partition modes.
- Cardinality with the default `read_stats_from_data=False` is often unknown for Direct Lake (storage metadata only). Set the opt-in to compute distinct counts; that can page Direct Lake columns into memory and should run off-peak.
- Older semantic-link-labs builds (before `visualize=False`) will still display the VertiPaq HTML widget once per model; the returned DataFrames are still collected.
- `SAVE_TO_LAKEHOUSE=True` requires an attached Lakehouse (or explicit `output_lakehouse` / `output_workspace`). Semantic models remain untouched.

# Dynamic Time Intelligence with Calculation Groups

> **Kurzbeschreibung (DE):** Calculation-Group-Muster für dynamische Time Intelligence (YTD, MTD, QTD, PY, YoY, YoY %) ohne Measure-Explosion – inkl. dynamischer Format Strings. Statt N×M Measures ein Slicer über alle expliziten Basis-Measures.

![Dynamic time intelligence with calculation groups — one slicer, any measure](./diagram.png)

## Problem

Classic time intelligence copies the same DAX for every base measure: Sales YTD, Sales MTD, Sales PY, Sales YoY %, Margin YTD, and so on. With N measures and M variants the model grows to **N × M** measures. Copy-pasted expressions drift apart, percent and currency formats are inconsistent, and report authors pick from a long measure list instead of one time-intelligence slicer.

## Best-Practice Solution

Keep **lean base measures** (Sales, Margin, Qty — no time logic) and put the variants in one **calculation group**. Each item wraps `SELECTEDMEASURE()` with a time-intelligence function. One slicer or matrix column then applies Current / MTD / QTD / YTD / PY / PY YTD / YoY / YoY % to every explicit measure.

This snippet provides:

1. **`time-intelligence.tmdl`** — a `Time Intelligence` table (column `Time Calculation`, precedence **20**) for Power BI Desktop TMDL view or Tabular Editor. Items use `CALCULATE ( SELECTEDMEASURE (), … )` with `DATESMTD` / `DATESQTD` / `DATESYTD` / `SAMEPERIODLASTYEAR` against a parameterised `'Date'[Date]` column. YoY % uses `DIVIDE`. Future dates stay blank by intersecting each window with dates ≤ the last date where the selected measure is non-blank. YoY % sets `formatStringDefinition` to `"0.0 %"`; the other items keep `SELECTEDMEASUREFORMATSTRING()`.
2. **`create_time_intelligence_calc_group.py`** — a Fabric Python notebook that uses Semantic Link Labs **TOMWrapper** (`connect_semantic_model`) to add or update the same group on a target semantic model. Config sits at the top (workspace, dataset, date table/column, fiscal year-end, item list). **`DRY_RUN = True`** by default: read-only connection, prerequisite checks, printed plan, no save. Re-running updates existing items instead of creating duplicates.
3. **`validate_time_intelligence.dax`** — a DAX query (`EVALUATE SUMMARIZECOLUMNS` over year/month × `'Time Intelligence'[Time Calculation]` with a `[Sales]` placeholder) to inspect results.

Creating a calculation group sets **`DiscourageImplicitMeasures = True`** on the model (TOMWrapper does this in `add_calculation_group`). Implicit column aggregations stop working; reports must use explicit measures.

`DATESYTD` accepts an optional **year_end_date** (for example `"6-30"`). Leave `fiscal_year_end` empty for a calendar year; set it in the notebook config or edit the YTD / PY YTD items in the TMDL.

## Prerequisites

- A semantic model at **compatibility 1500+** (required for calculation groups). Power BI Desktop and Fabric models are typically already there. This script does **not** call `set_compatibility_level`.
- A **marked date table**: contiguous daily calendar, `DateTime` key, active relationship to the fact table. Time intelligence is wrong on a fact-table date column or a calendar with gaps.
- Explicit base measures (no time logic in the measure itself).
- **TMDL route:** Power BI Desktop (TMDL view) or Tabular Editor.
- **Notebook route:** Fabric Python notebook, `%pip install semantic-link-labs --q`, permission to read the workspace and model. A live apply needs **XMLA ReadWrite**. Always run against a **copy or dev model** first.

## Usage

### TMDL (Desktop / Tabular Editor)

1. Open the semantic model in Power BI Desktop (Model view → TMDL) or in Tabular Editor.
2. Copy `time-intelligence.tmdl`. Replace `'Date'[Date]` with your date table and column. For a fiscal year, add a second argument to `DATESYTD`, for example `DATESYTD ( 'Date'[Date], "6-30" )`.
3. Apply `createOrReplace`. Confirm the model shows `DiscourageImplicitMeasures`.
4. In a report, put an explicit measure in Values and `'Time Intelligence'[Time Calculation]` on columns or in a slicer.
5. Run `validate_time_intelligence.dax` in DAX query view (replace `[Sales]` and the date columns).

### Notebook (Semantic Link Labs)

Copy `create_time_intelligence_calc_group.py` into a Fabric notebook (after the `%pip` cell). Adjust the config at the top:

```python
DRY_RUN = True  # keep True until the plan looks correct

CONFIG = TimeIntelConfig(
    workspace=None,                 # None = notebook workspace; e.g. "Sales Analytics"
    dataset="Semantic model name",  # e.g. "Sales"
    date_table="Date",
    date_column="Date",
    fiscal_year_end=None,           # e.g. "6-30" for years ending 30 June
    calc_group_name="Time Intelligence",
    calc_group_column="Time Calculation",
    precedence=20,
    items=("Current", "MTD", "QTD", "YTD", "PY", "PY YTD", "YoY", "YoY %"),
    dry_run=DRY_RUN,
)
```

1. Create a Python notebook in a workspace that can see the **dev copy** of the semantic model.
2. Run `%pip install semantic-link-labs --q`, then restart the kernel if prompted.
3. Paste the script. Set `dataset`, `date_table`, and `date_column`. Keep `DRY_RUN = True`.
4. Run the notebook. It connects with `readonly=True` and checks:
   - date table exists
   - date column is DateTime
   - table is marked as a date table, or a warning that the calendar must be contiguous
   - compatibility ≥ 1500
   - no non-calculation-group table with the same name
   - current `DiscourageImplicitMeasures` value
5. Review the printed plan (create vs update vs keep). Nothing is saved.
6. Set `DRY_RUN = False` only on that copy/dev model and run again. TOM is opened with `readonly=False` and **saves when the `with` block exits**.
7. Run `validate_time_intelligence.dax` against the updated model.

Re-running with the same names **updates** expressions, ordinals, and format strings. Extra calculation items that are not in `CONFIG.items` are left unchanged.

### APIs used (semantic-link-labs)

| Call | Role |
| --- | --- |
| `sempy_labs.tom.connect_semantic_model(dataset, workspace, readonly)` | TOM session. `readonly=False` persists on exit. |
| `tom.add_calculation_group(name, precedence, …, column_name=)` | Creates the group and sets `DiscourageImplicitMeasures = True`. |
| `tom.add_calculation_item(..., format_string_expression=)` | Creates an item, including YoY % format. |
| `tom.update_calculation_item` | Updates expression, ordinal, description on re-run. |
| `tom.is_date_table` / `tom.model.Database.CompatibilityLevel` | Prerequisite checks. |
| `tom.set_sort_by_column` | Sorts `Time Calculation` by hidden `Ordinal`. |

**Caveat:** In current `sempy_labs` source, `update_calculation_item(..., format_string_expression=)` assigns a `FormatStringDefinition` object to `.Expression`. The script sets `FormatStringDefinition.Expression` on the TOM object instead, or removes and re-adds the item with `add_calculation_item` if no definition exists.

## Precedence, format strings, and other features

**Precedence.** The group uses **20**, matching the Microsoft Learn time-intelligence example. When several calculation groups are in the same query, **higher precedence is applied first**. If you already have a currency-conversion group, keep this one at a higher precedence than conversion so YoY % still formats as a percent after conversion, or the reverse if conversion must win. Do not give two groups the same precedence.

**Format strings.** An item with no format-string expression keeps the base measure format. This snippet sets `SELECTEDMEASUREFORMATSTRING()` on Current, MTD, QTD, YTD, PY, PY YTD, and YoY so currency stays currency and units stay units. YoY % overrides to `"0.0 %"` so 0.113 displays as 11.3 %. A measure’s own dynamic format string has **lower** precedence than any calculation group.

**Field parameters.** A field parameter that switches base measures still sits in Values; the calculation group applies to whichever measure is selected. Put the parameter and `Time Calculation` on different axes (for example parameter on rows, time calc on columns).

**Visual calculations.** Visual calculations run after the visual query. Model calculation groups do **not** apply to them. Use visual-level `TOTALYTD` / `PREVIOUSYEAR` (or a separate visual calculation) if you need time intel only in that visual.

**Selection.** With no slicer selection, calculation items are not applied (the base measure is shown). Multi-select of items is usually misleading; keep the slicer single-select.

## Limitations

- `DATESYTD` / `DATESMTD` / `DATESQTD` / `SAMEPERIODLASTYEAR` follow the **Gregorian** calendar. A 4-4-5 or week-based fiscal calendar needs a different pattern (custom year/week columns, not this group).
- `fiscal_year_end` only shifts the `DATESYTD` year boundary (for example 30 June). It does not build a fiscal date table.
- `SAMEPERIODLASTYEAR` needs a **day-grain** date column. At month grain use `DATEADD ( 'Date'[Date], -1, YEAR )` instead (commented in the TMDL as equivalent at day grain).
- The “last date with data” guard evaluates `SELECTEDMEASURE()` with `REMOVEFILTERS` on the date table. That is the usual pattern when the model has no `DatesWithSales` column; on a very large model a calculated column `'Date'[DatesWithSales] = 'Date'[Date] <= MAX ( Fact[Date] )` is cheaper — then filter `'Date'[DatesWithSales] = TRUE` inside `CALCULATETABLE`.
- Calculation groups do not work with **implicit measures** (`DiscourageImplicitMeasures` is set True).
- Direct Lake models can host calculation groups (the group itself is an Import calculated table). XMLA ReadWrite is still required for the notebook live path.
- The notebook does not refresh, reframe, or deploy the model. It only mutates TOM calculation-group objects.
- `validate_time_intelligence.dax` shows raw numbers in DAX query view; confirm the YoY % format in a matrix visual.

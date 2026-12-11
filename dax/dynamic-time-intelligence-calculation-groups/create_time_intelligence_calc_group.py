"""Add or update a Time Intelligence calculation group on a semantic model.

Microsoft Fabric notebook script. Uses Semantic Link Labs TOMWrapper
(``sempy_labs.tom.connect_semantic_model``) to create a calculation group
named ``Time Intelligence`` with items Current, MTD, QTD, YTD, PY, PY YTD,
YoY, and YoY % — so one slicer applies YTD/MTD/… to every explicit base
measure instead of exploding N × M measures.

Verified against semantic-link-labs **0.19.x / GitHub main**
(``src/sempy_labs/tom/_model.py``):

* ``connect_semantic_model(dataset, workspace, readonly)``
* ``add_calculation_group(name, precedence, description, hidden, column_name)``
  — also sets ``model.DiscourageImplicitMeasures = True``
* ``add_calculation_item(..., format_string_expression=...)``
* ``update_calculation_item`` for expression / ordinal / description
* ``is_date_table``, ``set_sort_by_column``
* ``remove_object`` (fallback when a format-string definition must be created)

``update_calculation_item(..., format_string_expression=)`` in current source
assigns a ``FormatStringDefinition`` object to ``.Expression`` (a string).
This script therefore sets format strings on the TOM object directly, or
removes and re-adds the item via ``add_calculation_item``.

``DRY_RUN = True`` (default) opens the model read-only, validates
prerequisites, and prints the plan. Set it to False only against a copy or
dev model: ``readonly=False`` saves on context-manager exit (XMLA ReadWrite).

Requires Semantic Link Labs in a Fabric notebook:

    %pip install semantic-link-labs --q
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# ---------------------------------------------------------------------------
# Config (edit before a live run)
# ---------------------------------------------------------------------------

# True: validate and print the plan, never save. False: write to the model.
DRY_RUN = True

# Calculation groups require compatibility 1500+. Dynamic format strings on
# items need 1470+, which 1500 already covers.
MIN_COMPATIBILITY_LEVEL = 1500

DEFAULT_PRECEDENCE = 20  # Microsoft Learn time-intelligence example
DEFAULT_CALC_GROUP_NAME = "Time Intelligence"
DEFAULT_CALC_GROUP_COLUMN = "Time Calculation"
ORDINAL_COLUMN_NAME = "Ordinal"
YOY_PCT_FORMAT = "0.0 %"
KEEP_BASE_FORMAT = "SELECTEDMEASUREFORMATSTRING()"

ITEM_NAMES = (
    "Current",
    "MTD",
    "QTD",
    "YTD",
    "PY",
    "PY YTD",
    "YoY",
    "YoY %",
)

_FISCAL_YEAR_END_RE = re.compile(r"^\d{1,2}[-/]\d{1,2}$")


@dataclass(frozen=True)
class TimeIntelConfig:
    """Target model and calculation-group options.

    ``dry_run=True`` never persists. Live runs require XMLA ReadWrite.
    """

    workspace: str | None = None  # None = notebook / attached-lakehouse workspace
    dataset: str = "Semantic model name"
    date_table: str = "Date"
    date_column: str = "Date"
    # Calendar year when None. Fiscal example: "6-30" (DATESYTD year_end_date).
    fiscal_year_end: str | None = None
    calc_group_name: str = DEFAULT_CALC_GROUP_NAME
    calc_group_column: str = DEFAULT_CALC_GROUP_COLUMN
    precedence: int = DEFAULT_PRECEDENCE
    description: str = (
        "Time intelligence (YTD, MTD, QTD, PY, YoY, YoY %) via SELECTEDMEASURE."
    )
    items: tuple[str, ...] = ITEM_NAMES
    dry_run: bool = True


CONFIG = TimeIntelConfig(
    workspace=None,  # e.g. "Sales Analytics"
    dataset="Semantic model name",  # e.g. "Sales"
    date_table="Date",
    date_column="Date",
    fiscal_year_end=None,  # e.g. "6-30" for years ending 30 June
    calc_group_name=DEFAULT_CALC_GROUP_NAME,
    calc_group_column=DEFAULT_CALC_GROUP_COLUMN,
    precedence=DEFAULT_PRECEDENCE,
    items=ITEM_NAMES,
    dry_run=DRY_RUN,
)


@dataclass(frozen=True)
class CalcItemSpec:
    """One calculation item to create or update."""

    name: str
    ordinal: int
    expression: str
    format_string_expression: str
    description: str


@dataclass(frozen=True)
class PlannedAction:
    """One row of the dry-run / apply summary."""

    object_type: str
    name: str
    action: str
    detail: str


# ---------------------------------------------------------------------------
# Pure helpers (no Fabric / sempy imports — covered by local tests)
# ---------------------------------------------------------------------------


def quote_dax_table(name: str) -> str:
    """Quote a table name for DAX (single quotes, doubled inside)."""
    text = str(name or "").strip()
    if not text:
        raise ValueError("Date table name must not be empty.")
    return "'" + text.replace("'", "''") + "'"


def quote_dax_column(table_name: str, column_name: str) -> str:
    """Return ``'Table'[Column]`` with DAX quoting."""
    column = str(column_name or "").strip()
    if not column:
        raise ValueError("Date column name must not be empty.")
    return f"{quote_dax_table(table_name)}[{column.replace(']', ']]')}]"


def validate_fiscal_year_end(value: str | None) -> str | None:
    """Return a DATESYTD year_end_date literal, or None for calendar year.

    Accepts ``6-30`` / ``12/31`` (day-month as used by DATESYTD). Empty string
    is treated as None.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if not _FISCAL_YEAR_END_RE.match(text):
        raise ValueError(
            f"fiscal_year_end={value!r} is not a DATESYTD year_end_date "
            "(expected '6-30' or '12/31')."
        )
    return text


def datesytd_call(date_ref: str, fiscal_year_end: str | None) -> str:
    """DATESYTD (<date> [, \"<year_end>\"]) call for the configured calendar."""
    year_end = validate_fiscal_year_end(fiscal_year_end)
    if year_end is None:
        return f"DATESYTD ( {date_ref} )"
    return f'DATESYTD ( {date_ref}, "{year_end}" )'


def last_date_with_data_var(date_table: str, date_ref: str) -> str:
    """DAX VAR that is the last date where SELECTEDMEASURE() is non-blank."""
    return (
        "VAR LastDateWithData =\n"
        "    CALCULATE (\n"
        f"        MAX ( {date_ref} ),\n"
        f"        REMOVEFILTERS ( {quote_dax_table(date_table)} ),\n"
        "        NOT ISBLANK ( SELECTEDMEASURE () )\n"
        "    )"
    )


def calculate_with_window(window_dax: str) -> str:
    """CALCULATE SELECTEDMEASURE over a time-intel table, clipped to last data date."""
    return (
        "CALCULATE (\n"
        "        SELECTEDMEASURE (),\n"
        "        CALCULATETABLE (\n"
        f"            {window_dax},\n"
        "            '___date___' <= LastDateWithData\n"
        "        )\n"
        "    )"
    )


def _clip_placeholder(expression: str, date_ref: str) -> str:
    """Replace the internal date clip placeholder with the real column ref."""
    return expression.replace("'___date___'", date_ref)


def item_expression(
    item_name: str,
    *,
    date_table: str,
    date_column: str,
    fiscal_year_end: str | None = None,
) -> str:
    """DAX expression for one calculation item (SELECTEDMEASURE + time intel)."""
    if item_name not in ITEM_NAMES:
        raise ValueError(f"Unknown calculation item {item_name!r}.")
    date_ref = quote_dax_column(date_table, date_column)
    last = last_date_with_data_var(date_table, date_ref)
    ytd = datesytd_call(date_ref, fiscal_year_end)
    current_calc = (
        "CALCULATE (\n"
        "        SELECTEDMEASURE (),\n"
        f"        KEEPFILTERS ( {date_ref} <= LastDateWithData )\n"
        "    )"
    )
    py_window = f"SAMEPERIODLASTYEAR ( {date_ref} )"
    py_calc = _clip_placeholder(calculate_with_window(py_window), date_ref)

    if item_name == "Current":
        body = f"RETURN\n    {current_calc}"
    elif item_name == "MTD":
        body = f"RETURN\n    {_clip_placeholder(calculate_with_window(f'DATESMTD ( {date_ref} )'), date_ref)}"
    elif item_name == "QTD":
        body = f"RETURN\n    {_clip_placeholder(calculate_with_window(f'DATESQTD ( {date_ref} )'), date_ref)}"
    elif item_name == "YTD":
        body = f"RETURN\n    {_clip_placeholder(calculate_with_window(ytd), date_ref)}"
    elif item_name == "PY":
        body = f"RETURN\n    {py_calc}"
    elif item_name == "PY YTD":
        nested = f"DATESYTD ( SAMEPERIODLASTYEAR ( {date_ref} )"
        year_end = validate_fiscal_year_end(fiscal_year_end)
        window = f'{nested}, "{year_end}" )' if year_end else f"{nested} )"
        body = f"RETURN\n    {_clip_placeholder(calculate_with_window(window), date_ref)}"
    elif item_name == "YoY":
        body = (
            f"VAR CurrentValue =\n    {current_calc}\n"
            f"VAR PriorValue =\n    {py_calc}\n"
            "RETURN\n    CurrentValue - PriorValue"
        )
    else:  # YoY %
        body = (
            f"VAR CurrentValue =\n    {current_calc}\n"
            f"VAR PriorValue =\n    {py_calc}\n"
            "RETURN\n    DIVIDE ( CurrentValue - PriorValue, PriorValue )"
        )
    return f"{last}\n{body}"


def format_string_for_item(item_name: str) -> str:
    """Format-string DAX for an item: percent for YoY %, else keep the measure."""
    if item_name == "YoY %":
        return f'"{YOY_PCT_FORMAT}"'
    return KEEP_BASE_FORMAT


def item_description(item_name: str, fiscal_year_end: str | None) -> str:
    """Short description stored on the calculation item."""
    year_end = validate_fiscal_year_end(fiscal_year_end)
    fiscal_note = (
        f" Fiscal year-end {year_end}." if year_end and item_name in {"YTD", "PY YTD"} else ""
    )
    texts = {
        "Current": "Selected measure in the current filter context; blanks after last date with data.",
        "MTD": "Month-to-date (DATESMTD), clipped to dates with data.",
        "QTD": "Quarter-to-date (DATESQTD), clipped to dates with data.",
        "YTD": "Year-to-date (DATESYTD), clipped to dates with data.",
        "PY": "Prior year (SAMEPERIODLASTYEAR), same number of days as current.",
        "PY YTD": "Prior-year year-to-date (DATESYTD of SAMEPERIODLASTYEAR).",
        "YoY": "Current minus prior year (keeps the base measure format).",
        "YoY %": 'Year-over-year percent via DIVIDE; format "0.0 %".',
    }
    return texts[item_name] + fiscal_note


def build_item_specs(config: TimeIntelConfig) -> list[CalcItemSpec]:
    """Build calculation-item specs from the configured name list and date column."""
    if not config.items:
        raise ValueError("items must not be empty.")
    unknown = [name for name in config.items if name not in ITEM_NAMES]
    if unknown:
        raise ValueError(f"Unknown calculation item(s): {unknown}. Allowed: {ITEM_NAMES}")
    ordinal_by_name = {name: index for index, name in enumerate(ITEM_NAMES)}
    specs: list[CalcItemSpec] = []
    for name in config.items:
        specs.append(
            CalcItemSpec(
                name=name,
                ordinal=ordinal_by_name[name],
                expression=item_expression(
                    name,
                    date_table=config.date_table,
                    date_column=config.date_column,
                    fiscal_year_end=config.fiscal_year_end,
                ),
                format_string_expression=format_string_for_item(name),
                description=item_description(name, config.fiscal_year_end),
            )
        )
    return specs


def validate_config(config: TimeIntelConfig) -> None:
    """Raise ValueError when static config is not usable."""
    if not str(config.dataset or "").strip():
        raise ValueError("dataset must be the name or ID of the target semantic model.")
    if not str(config.date_table or "").strip() or not str(config.date_column or "").strip():
        raise ValueError("date_table and date_column are required.")
    if not str(config.calc_group_name or "").strip():
        raise ValueError("calc_group_name must not be empty.")
    if not str(config.calc_group_column or "").strip():
        raise ValueError("calc_group_column must not be empty.")
    if config.precedence < 0:
        raise ValueError("precedence must be greater than or equal to 0.")
    validate_fiscal_year_end(config.fiscal_year_end)
    build_item_specs(config)


def _normalize_name(value: Any) -> str:
    """Case-fold a TOM / config name for comparisons."""
    return str(value or "").strip().lower()


def _enum_name(value: Any) -> str:
    """TOM enum to short name (DataType.DateTime -> DateTime)."""
    if value is None:
        return ""
    return str(value).strip().split(".")[-1]


def expressions_equivalent(left: str, right: str) -> bool:
    """True when two DAX strings match ignoring whitespace and case."""
    def compact(text: str) -> str:
        return re.sub(r"\s+", "", str(text or "")).strip().lower()

    return compact(left) == compact(right)


def format_string_equivalent(left: str | None, right: str | None) -> bool:
    """True when two format-string expressions match ignoring quotes/whitespace."""
    def compact(text: str | None) -> str:
        value = str(text or "").strip().strip('"').strip()
        return re.sub(r"\s+", "", value).lower()

    return compact(left) == compact(right)


# ---------------------------------------------------------------------------
# TOM inspection (requires a connected TOMWrapper)
# ---------------------------------------------------------------------------


def _find_table(tom: Any, table_name: str) -> Any | None:
    """Return a TOM table by name (case-insensitive), or None."""
    wanted = _normalize_name(table_name)
    for table in tom.model.Tables:
        if _normalize_name(table.Name) == wanted:
            return table
    return None


def _find_column(table: Any, column_name: str) -> Any | None:
    """Return a TOM column by name (case-insensitive), or None."""
    wanted = _normalize_name(column_name)
    for column in table.Columns:
        if _normalize_name(column.Name) == wanted:
            return column
    return None


def _is_datetime_column(column: Any) -> bool:
    """True for DateTime / Date TOM data types."""
    token = _enum_name(getattr(column, "DataType", None)).lower()
    return token in {"datetime", "date"} or "date" in token


def _is_calculation_group(table: Any) -> bool:
    """True when the table has a CalculationGroup object."""
    return getattr(table, "CalculationGroup", None) is not None


def _calculation_items(table: Any) -> dict[str, Any]:
    """Map item name -> TOM CalculationItem."""
    group = getattr(table, "CalculationGroup", None)
    if group is None:
        return {}
    return {str(item.Name): item for item in group.CalculationItems}


def _format_string_expression(item: Any) -> str | None:
    """Read FormatStringDefinition.Expression when present."""
    fsd = getattr(item, "FormatStringDefinition", None)
    if fsd is None:
        return None
    return getattr(fsd, "Expression", None)


def inspect_prerequisites(tom: Any, config: TimeIntelConfig) -> list[str]:
    """Return blocking prerequisite errors (empty list = OK to proceed).

    Warnings are printed but not returned. Date table must exist; the date
    column must be DateTime. A marked date table (DataCategory Time + key)
    is preferred; if the table is not marked, a contiguous-column note is
    printed and the run still proceeds (time intelligence will be wrong on
    a non-contiguous calendar).
    """
    errors: list[str] = []
    database = getattr(tom.model, "Database", None)
    compat = getattr(database, "CompatibilityLevel", None) if database is not None else None
    if compat is None:
        errors.append("Could not read Database.CompatibilityLevel.")
    elif int(compat) < MIN_COMPATIBILITY_LEVEL:
        errors.append(
            f"Compatibility level is {compat}; calculation groups require "
            f"{MIN_COMPATIBILITY_LEVEL}+. Raise it in Power BI Desktop / XMLA "
            "before running a live apply (this script does not call "
            "set_compatibility_level)."
        )
    else:
        print(f"Compatibility level: {compat} (OK, >= {MIN_COMPATIBILITY_LEVEL}).")

    date_table = _find_table(tom, config.date_table)
    if date_table is None:
        errors.append(
            f"Date table {config.date_table!r} was not found. "
            "Time intelligence functions need a dedicated calendar table."
        )
        return errors

    date_column = _find_column(date_table, config.date_column)
    if date_column is None:
        errors.append(
            f"Column {config.date_column!r} was not found on table {config.date_table!r}."
        )
        return errors
    if not _is_datetime_column(date_column):
        errors.append(
            f"{config.date_table}[{config.date_column}] has data type "
            f"{_enum_name(date_column.DataType)!r}; a DateTime (or Date) column is required."
        )

    marked = False
    try:
        marked = bool(tom.is_date_table(date_table.Name))
    except Exception as exc:
        print(f"  is_date_table failed: {exc}")
    if marked:
        print(
            f"Date table {date_table.Name!r} is marked as a date table "
            f"(column {date_column.Name!r})."
        )
    else:
        print(
            f"Warning: {date_table.Name!r} is not marked as a date table "
            "(DataCategory Time + DateTime key). Mark it in the model, or confirm "
            f"{date_column.Name!r} is a contiguous daily calendar. Time intelligence "
            "returns incorrect results on gaps or a fact-table date column."
        )

    existing = _find_table(tom, config.calc_group_name)
    if existing is not None and not _is_calculation_group(existing):
        errors.append(
            f"Table {config.calc_group_name!r} already exists and is not a "
            "calculation group. Rename the existing table or choose another "
            "calc_group_name; this script will not replace it."
        )

    discourage = bool(getattr(tom.model, "DiscourageImplicitMeasures", False))
    print(
        "DiscourageImplicitMeasures: "
        + ("True (implicit measures already disabled)." if discourage else "False (will be set True; explicit measures required).")
    )
    return errors


def plan_actions(tom: Any, config: TimeIntelConfig) -> list[PlannedAction]:
    """Describe creates/updates without writing. Call after prerequisites pass."""
    specs = build_item_specs(config)
    actions: list[PlannedAction] = []
    existing = _find_table(tom, config.calc_group_name)

    if existing is None:
        actions.append(
            PlannedAction(
                "calculation_group",
                config.calc_group_name,
                "create",
                f"precedence={config.precedence}; column={config.calc_group_column!r}",
            )
        )
        for spec in specs:
            actions.append(
                PlannedAction(
                    "calculation_item",
                    spec.name,
                    "create",
                    f"ordinal={spec.ordinal}; format={spec.format_string_expression}",
                )
            )
        actions.append(
            PlannedAction(
                "model",
                "DiscourageImplicitMeasures",
                "set",
                "True (add_calculation_group sets this automatically)",
            )
        )
        return actions

    group = existing.CalculationGroup
    current_prec = getattr(group, "Precedence", None)
    if current_prec != config.precedence:
        actions.append(
            PlannedAction(
                "calculation_group",
                config.calc_group_name,
                "update",
                f"precedence {current_prec} -> {config.precedence}",
            )
        )
    else:
        actions.append(
            PlannedAction(
                "calculation_group",
                config.calc_group_name,
                "keep",
                f"already present; precedence={current_prec}",
            )
        )

    visible = [
        column
        for column in existing.Columns
        if not bool(getattr(column, "IsHidden", False))
        and _normalize_name(column.Name) != _normalize_name(ORDINAL_COLUMN_NAME)
    ]
    if visible and _normalize_name(visible[0].Name) != _normalize_name(config.calc_group_column):
        actions.append(
            PlannedAction(
                "column",
                str(visible[0].Name),
                "keep",
                f"existing calc-group column kept (configured name is {config.calc_group_column!r}); "
                "renaming would break reports",
            )
        )

    items = _calculation_items(existing)
    for spec in specs:
        current = items.get(spec.name)
        if current is None:
            # Case-insensitive fallback
            current = next(
                (item for name, item in items.items() if _normalize_name(name) == _normalize_name(spec.name)),
                None,
            )
        if current is None:
            actions.append(
                PlannedAction(
                    "calculation_item",
                    spec.name,
                    "create",
                    f"ordinal={spec.ordinal}; format={spec.format_string_expression}",
                )
            )
            continue
        current_expr = getattr(current, "Expression", "") or ""
        current_ord = getattr(current, "Ordinal", None)
        current_fmt = _format_string_expression(current)
        changes: list[str] = []
        if not expressions_equivalent(current_expr, spec.expression):
            changes.append("expression")
        if current_ord != spec.ordinal:
            changes.append(f"ordinal {current_ord} -> {spec.ordinal}")
        if not format_string_equivalent(current_fmt, spec.format_string_expression):
            changes.append(f"format {current_fmt!r} -> {spec.format_string_expression}")
        actions.append(
            PlannedAction(
                "calculation_item",
                spec.name,
                "update" if changes else "keep",
                "; ".join(changes) if changes else f"ordinal={spec.ordinal}",
            )
        )

    extras = [
        name
        for name in items
        if _normalize_name(name) not in {_normalize_name(spec.name) for spec in specs}
    ]
    for name in extras:
        actions.append(
            PlannedAction(
                "calculation_item",
                name,
                "keep",
                "present in the model but not in CONFIG.items (left unchanged)",
            )
        )

    discourage = bool(getattr(tom.model, "DiscourageImplicitMeasures", False))
    actions.append(
        PlannedAction(
            "model",
            "DiscourageImplicitMeasures",
            "keep" if discourage else "set",
            "True" if discourage else "False -> True",
        )
    )
    return actions


def print_plan(actions: list[PlannedAction], *, dry_run: bool) -> None:
    """Print the planned or applied actions."""
    mode = "DRY-RUN" if dry_run else "LIVE"
    print(f"\n=== Time Intelligence calculation group ({mode}) ===")
    if not actions:
        print("Nothing to do.")
        return
    width_type = max(len("type"), max(len(row.object_type) for row in actions))
    width_name = max(len("name"), max(len(row.name) for row in actions))
    width_action = max(len("action"), max(len(row.action) for row in actions))
    header = f"{'type':<{width_type}}  {'name':<{width_name}}  {'action':<{width_action}}  detail"
    print(header)
    print("-" * len(header))
    for row in actions:
        print(
            f"{row.object_type:<{width_type}}  {row.name:<{width_name}}  "
            f"{row.action:<{width_action}}  {row.detail}"
        )


# ---------------------------------------------------------------------------
# Apply (XMLA ReadWrite; skipped when dry_run=True)
# ---------------------------------------------------------------------------


def _set_item_format_string(tom: Any, table_name: str, spec: CalcItemSpec) -> None:
    """Set FormatStringDefinition.Expression without the buggy update_ helper.

    Current semantic-link-labs ``update_calculation_item`` assigns a
    FormatStringDefinition object to ``.Expression``. Prefer mutating the TOM
    object; if no definition exists and TOM types cannot be constructed,
    remove and re-add the item via ``add_calculation_item``.
    """
    table = _find_table(tom, table_name)
    item = _calculation_items(table).get(spec.name)
    if item is None:
        return
    fsd = getattr(item, "FormatStringDefinition", None)
    if fsd is not None:
        fsd.Expression = spec.format_string_expression
        return
    try:
        import Microsoft.AnalysisServices.Tabular as TOM

        created = TOM.FormatStringDefinition()
        created.Expression = spec.format_string_expression
        item.FormatStringDefinition = created
        return
    except Exception as exc:
        print(
            f"  Could not construct FormatStringDefinition for {spec.name!r} ({exc}); "
            "re-adding the item via add_calculation_item."
        )
    tom.remove_object(item)
    tom.add_calculation_item(
        table_name=table.Name,
        calculation_item_name=spec.name,
        expression=spec.expression,
        ordinal=spec.ordinal,
        description=spec.description,
        format_string_expression=spec.format_string_expression,
    )


def apply_plan(tom: Any, config: TimeIntelConfig, actions: list[PlannedAction]) -> None:
    """Create or update the calculation group. Caller opened readonly=False."""
    specs = build_item_specs(config)
    table = _find_table(tom, config.calc_group_name)

    if table is None:
        print(
            f"Creating calculation group {config.calc_group_name!r} "
            f"(precedence={config.precedence}, column={config.calc_group_column!r})."
        )
        table = tom.add_calculation_group(
            name=config.calc_group_name,
            precedence=config.precedence,
            description=config.description,
            hidden=False,
            column_name=config.calc_group_column,
        )
        try:
            tom.set_sort_by_column(
                table_name=table.Name,
                column_name=config.calc_group_column,
                sort_by_column=ORDINAL_COLUMN_NAME,
            )
        except Exception as exc:
            print(f"  set_sort_by_column skipped: {exc}")
    else:
        group = table.CalculationGroup
        if getattr(group, "Precedence", None) != config.precedence:
            group.Precedence = config.precedence
        if config.description and getattr(table, "Description", None) != config.description:
            table.Description = config.description

    tom.model.DiscourageImplicitMeasures = True
    table_name = table.Name

    existing = _calculation_items(table)
    existing_by_norm = {_normalize_name(name): item for name, item in existing.items()}

    for spec in specs:
        current = existing.get(spec.name) or existing_by_norm.get(_normalize_name(spec.name))
        if current is None:
            print(f"  Adding calculation item {spec.name!r}.")
            tom.add_calculation_item(
                table_name=table_name,
                calculation_item_name=spec.name,
                expression=spec.expression,
                ordinal=spec.ordinal,
                description=spec.description,
                format_string_expression=spec.format_string_expression,
            )
            continue
        print(f"  Updating calculation item {spec.name!r}.")
        tom.update_calculation_item(
            table_name=table_name,
            calculation_item_name=current.Name,
            expression=spec.expression,
            ordinal=spec.ordinal,
            description=spec.description,
        )
        _set_item_format_string(tom, table_name, spec)

    extras = [
        action.name
        for action in actions
        if action.object_type == "calculation_item" and action.action == "keep"
        and "not in CONFIG.items" in action.detail
    ]
    if extras:
        print(
            "  Left unchanged (not in CONFIG.items): "
            + ", ".join(extras)
        )


def _show_actions(actions: list[PlannedAction]) -> None:
    """Display the plan as a DataFrame in a Fabric notebook when pandas is present."""
    try:
        import pandas as pd

        frame = pd.DataFrame([action.__dict__ for action in actions])
        try:
            display(frame)  # noqa: F821  Fabric notebook builtin
        except NameError:
            print(frame.to_string(index=False))
    except ImportError:
        pass


def _connect(config: TimeIntelConfig, *, readonly: bool):
    """Open TOMWrapper via connect_semantic_model (documented Semantic Link Labs API)."""
    from sempy_labs.tom import connect_semantic_model

    kwargs: dict[str, Any] = {
        "dataset": config.dataset,
        "readonly": readonly,
    }
    if config.workspace:
        kwargs["workspace"] = config.workspace
    return connect_semantic_model(**kwargs)


def run(config: TimeIntelConfig | None = None) -> list[PlannedAction]:
    """Validate prerequisites and optionally write the calculation group.

    Returns the list of planned/applied actions. Never writes when
    ``config.dry_run`` is True (TOM is opened ``readonly=True``).
    """
    cfg = config or CONFIG
    validate_config(cfg)
    year_end = validate_fiscal_year_end(cfg.fiscal_year_end)
    mode = "DRY-RUN" if cfg.dry_run else "LIVE"
    print(
        f"Starting Time Intelligence calculation group ({mode}); "
        f"dataset={cfg.dataset!r}; workspace={cfg.workspace!r}; "
        f"date={quote_dax_column(cfg.date_table, cfg.date_column)}; "
        f"fiscal_year_end={year_end!r}; "
        f"group={cfg.calc_group_name!r}; items={list(cfg.items)}."
    )
    if not cfg.dry_run:
        print(
            "LIVE run: changes are saved when the TOM connection closes. "
            "Use a copy or dev semantic model first."
        )

    readonly = bool(cfg.dry_run)
    with _connect(cfg, readonly=readonly) as tom:
        errors = inspect_prerequisites(tom, cfg)
        if errors:
            print("\nPrerequisites failed:")
            for message in errors:
                print(f"  - {message}")
            raise RuntimeError("Prerequisites failed; no changes were written.")
        actions = plan_actions(tom, cfg)
        print_plan(actions, dry_run=cfg.dry_run)
        if cfg.dry_run:
            print(
                "\nNo changes were written (DRY_RUN=True). "
                "Set DRY_RUN = False and run against a copy/dev model to apply."
            )
        else:
            apply_plan(tom, cfg, actions)
            print(
                f"\nSaved calculation group {cfg.calc_group_name!r} on "
                f"{cfg.dataset!r}. Run validate_time_intelligence.dax next."
            )
        _show_actions(actions)
        return actions


# Notebook entry point. Tests import helpers without running this.
if __name__ == "__main__":
    summary_actions = run(CONFIG)

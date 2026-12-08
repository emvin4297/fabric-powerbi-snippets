"""VertiPaq memory analysis across multiple semantic models.

Read-only Microsoft Fabric notebook script. Discovers semantic models in one
or more workspaces, runs Semantic Link Labs ``vertipaq_analyzer`` (no export,
no refresh, no model writes), and consolidates column-level VertiPaq statistics
so you can see which columns across the estate consume the most memory.

Optional Lakehouse writes are off by default (``SAVE_TO_LAKEHOUSE = False``).

Verified against semantic-link-labs **0.19.0** (PyPI) and GitHub
``microsoft/semantic-link-labs`` (``src/sempy_labs/_vertipaq.py`` and
``src/sempy_labs/semantic_model/_vertipaq_analyzer.py``). The function returns
``dict[str, pandas.DataFrame]`` with keys ``Model Summary``, ``Tables``,
``Partitions``, ``Columns``, ``Relationships``, ``Hierarchies``. Column names
are still normalised defensively because older builds used the same titles
with slightly different extras (for example ``Source Column``).

``Cardinality`` is 0 in that Columns frame unless ``read_stats_from_data=True``
(``cast_to_type`` turns missing ``Column Cardinality`` into 0). This script
stores NaN when cardinality is still unknown (typical for Direct Lake).
Keep ``read_stats_from_data=False`` by default; set it True to compute
distinct counts (can page Direct Lake columns into memory; run off-peak).
Model ``total_size_bytes`` is labelled with ``size_source``.

Requires Semantic Link Labs in a Fabric notebook:

    %pip install semantic-link-labs --q
"""

from __future__ import annotations

import inspect
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import sempy.fabric as fabric
import sempy_labs as labs
from sempy_labs.tom import connect_semantic_model

# Set True only to persist the tidy column DataFrame to a Lakehouse Delta table.
# Default False: analysis is read-only (no model refresh, no VertiPaq export).
SAVE_TO_LAKEHOUSE = False

# ---------------------------------------------------------------------------
# Output schema (stable column order)
# ---------------------------------------------------------------------------

COLUMN_RESULT_COLUMNS = [
    "workspace_name",
    "workspace_id",
    "model_name",
    "model_id",
    "storage_mode",
    "table_name",
    "column_name",
    "column_type",
    "data_type",
    "cardinality",
    "total_size_bytes",
    "size_source",
    "dictionary_size_bytes",
    "data_size_bytes",
    "hierarchy_size_bytes",
    "pct_of_table",
    "pct_of_model",
    "encoding",
    "is_resident",
    "is_hidden",
    "used_in_relationship",
    "used_in_hierarchy",
    "table_row_count",
    "dictionary_share_pct",
    "hint_codes",
    "recommendation",
    "note",
    "error_message",
    "checked_at_utc",
]

MODEL_OVERVIEW_COLUMNS = [
    "workspace_name",
    "workspace_id",
    "model_name",
    "model_id",
    "storage_mode",
    "total_size_bytes",
    "size_source",
    "table_count",
    "column_count",
    "resident_column_count",
    "non_resident_column_count",
    "columns_with_hints",
    "error_message",
    "note",
    "checked_at_utc",
]

# vertipaq_analyzer dict keys: 0.19.0 / GitHub main use display titles;
# older builds used the same titles. Internal HTML helpers used dfModel/dfT/…
_SECTION_ALIASES = {
    "model": ("Model Summary", "Model", "dfModel", "model"),
    "tables": ("Tables", "Table", "dfT", "tables"),
    "partitions": ("Partitions", "Partition", "dfP", "partitions"),
    "columns": ("Columns", "Column", "colSize", "columns"),
    "relationships": ("Relationships", "Relationship", "dfR", "relationships"),
    "hierarchies": ("Hierarchies", "Hierarchy", "dfH_filt", "dfH", "hierarchies"),
}

_GUID_NAME_RE = re.compile(
    r"(guid|uuid|unique[\s_]?id|row[\s_]?id)",
    re.IGNORECASE,
)
_KEY_NAME_RE = re.compile(
    r"(^id$|_id$|id$|^key$|_key$|key$)",
    re.IGNORECASE,
)
_DAX_OBJECT_RE = re.compile(r"^'(.+)'\[(.+)\]$")
_UUID_VALUE_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

_TEXT_TYPES = {"string", "wstring", "text", "char", "nchar", "varchar", "nvarchar"}
_DATETIME_TYPES = {"datetime", "datetimezone", "date", "time", "datetime2"}
_CALCULATED_TYPES = {"calculated", "calculatedtablecolumn"}
_ROWNUMBER_TYPES = {"rownumber"}

_MODE_LABELS = {
    "directlake": "Direct Lake",
    "directquery": "DirectQuery",
    "import": "Import",
    "dual": "Dual",
    "push": "Push",
}

HINT_TEXT = {
    "HIGH_CARDINALITY_TEXT_KEY": (
        "High-cardinality text key/GUID-like column. Prefer an integer "
        "surrogate key, or keep this identifier out of Import/VertiPaq if it "
        "is only used as a unique key."
    ),
    "DATETIME_PRECISION": (
        "DateTime column with high cardinality. If time-of-day is unused, "
        "store Date only; otherwise split Date and Time (or round time) to "
        "cut dictionary and column size."
    ),
    "LARGE_DICTIONARY": (
        "Dictionary is a large share of this column's VertiPaq size, typical "
        "of high-cardinality text. Consider grouping, numeric codes, or not "
        "loading the raw text into the model."
    ),
    "HIDDEN_CANDIDATE_REVIEW": (
        "Candidate to review: this hidden column is large and is not used in "
        "relationships or hierarchies. Confirm it is not referenced by "
        "measures, calculation groups, or reports before removing it — this "
        "script does not prove it is unused."
    ),
    "LARGE_CALCULATED_COLUMN": (
        "Large calculated column (fully materialized in VertiPaq). Consider a "
        "measure, or compute the value in the Lakehouse/ETL instead of a "
        "calculated column."
    ),
}

DIRECT_LAKE_NOTE = (
    "Direct Lake: only resident (paged-in) columns report memory; results "
    "reflect current residency, not the full potential size of every column. "
    "Model size can differ a lot between runs as columns page in or out."
)
NOT_RESIDENT_NOTE = (
    "Direct Lake: this column is not resident (not paged in); reported memory "
    "may be zero and does not represent full potential size."
)
CARDINALITY_UNKNOWN_NOTE = (
    "Cardinality unknown (storage metadata only; typical for Direct Lake). "
    "Set read_stats_from_data=True to compute them; this can page Direct Lake "
    "columns into memory. High-cardinality, key, and datetime hints skipped."
)

# SQLBI VertiPaq Analyzer: DISCOVER_STORAGE_TABLES H$ ROWS_COUNT includes
# three system rows, so distinct count is ROWS_COUNT - 3.
_HIERARCHY_CARDINALITY_OFFSET = 3

_STORAGE_COLUMNS_QUERIES = (
    """SELECT [DIMENSION_NAME], [ATTRIBUTE_NAME], [COLUMN_ID], [COLUMN_ENCODING], [DICTIONARY_SIZE]
FROM $SYSTEM.DISCOVER_STORAGE_TABLE_COLUMNS
WHERE [COLUMN_TYPE] = 'BASIC_DATA'""",
    """EVALUATE
SELECTCOLUMNS(
    FILTER(INFO.STORAGETABLECOLUMNS(), [COLUMN_TYPE] = "BASIC_DATA"),
    "DIMENSION_NAME", [DIMENSION_NAME],
    "ATTRIBUTE_NAME", [ATTRIBUTE_NAME],
    "COLUMN_ID", [COLUMN_ID],
    "COLUMN_ENCODING", [COLUMN_ENCODING],
    "DICTIONARY_SIZE", [DICTIONARY_SIZE]
)""",
)
_STORAGE_HIERARCHY_QUERIES = (
    """SELECT [DIMENSION_NAME], [TABLE_ID], [ROWS_COUNT]
FROM $SYSTEM.DISCOVER_STORAGE_TABLES
WHERE LEFT([TABLE_ID], 2) = 'H$'""",
    """EVALUATE
SELECTCOLUMNS(
    FILTER(INFO.STORAGETABLES(), LEFT([TABLE_ID], 2) = "H$"),
    "DIMENSION_NAME", [DIMENSION_NAME],
    "TABLE_ID", [TABLE_ID],
    "ROWS_COUNT", [ROWS_COUNT]
)""",
)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AnalysisConfig:
    """Read-only run options. Semantic models are never modified.

    ``save_to_lakehouse=True`` only writes the result DataFrame to a Lakehouse
    Delta table. VertiPaq Analyzer is always called with ``export=None``.
    """

    # Empty tuple = notebook / attached-lakehouse workspace.
    workspaces: tuple[str, ...] = ()
    include_models: tuple[str, ...] = ()
    exclude_models: tuple[str, ...] = ()
    skip_default_semantic_models: bool = False
    top_n: int = 50
    # Cardinality at or above this value can trigger key/GUID and datetime hints.
    cardinality_threshold: int = 1_000_000
    # Size-based hints (dictionary, hidden, calculated) require at least this
    # share of model size (percent, e.g. 1.0 = 1%).
    min_model_share_pct: float = 1.0
    # Dictionary size / column total size (percent) to flag LARGE_DICTIONARY.
    dictionary_share_pct: float = 40.0
    # DateTime cardinality / table row count at or above this ratio is a hint
    # even when absolute cardinality is below cardinality_threshold.
    datetime_cardinality_ratio: float = 0.50
    datetime_min_cardinality: int = 10_000
    continue_on_error: bool = True
    # False (default): cardinality from storage metadata only — often unknown
    # for Direct Lake, so key/datetime hints usually do not fire. True computes
    # real distinct counts via vertipaq_analyzer(read_stats_from_data=True):
    # DAX DISTINCTCOUNT for Import, Spark/SQL for Direct Lake. That can page
    # Direct Lake columns into memory, takes longer, and should run off-peak;
    # it enables cardinality, key, and datetime hints.
    read_stats_from_data: bool = False
    save_to_lakehouse: bool = False
    output_workspace: str | None = None
    output_lakehouse: str | None = None
    output_table: str = "vertipaq_column_memory"
    output_write_mode: str = "append"


# Adjust this config before a scheduled run. Models are never modified.
CONFIG = AnalysisConfig(
    workspaces=(),  # e.g. ("Sales Analytics", "Finance")
    include_models=(),  # e.g. ("Sales",)
    exclude_models=(),  # e.g. ("Sandbox Model",)
    skip_default_semantic_models=False,
    top_n=50,
    cardinality_threshold=1_000_000,
    min_model_share_pct=1.0,
    dictionary_share_pct=40.0,
    datetime_cardinality_ratio=0.50,
    datetime_min_cardinality=10_000,
    continue_on_error=True,
    read_stats_from_data=False,  # True = DISTINCTCOUNT (pages Direct Lake in; run off-peak)
    save_to_lakehouse=SAVE_TO_LAKEHOUSE,  # keep False for a read-only run
    output_workspace=None,
    output_lakehouse=None,  # defaults to the lakehouse attached to the notebook
    output_table="vertipaq_column_memory",
    output_write_mode="append",
)


# ---------------------------------------------------------------------------
# Small helpers (defensive column names / types)
# ---------------------------------------------------------------------------


def _now_utc() -> datetime:
    """Current UTC time truncated to seconds (run timestamp)."""
    return datetime.now(timezone.utc).replace(microsecond=0)


def _normalize_name(value: Any) -> str:
    """Case-fold a name and strip Spark/SQL backticks for comparisons."""
    return str(value or "").strip().strip("`").lower()


def _enum_name(value: Any) -> str | None:
    """TOM / pandas enum to short name (e.g. DataType.String -> String)."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    if not text or text.lower() in {"none", "nan"}:
        return None
    return text.split(".")[-1]


def _pick_column(frame: pd.DataFrame, *candidates: str) -> str | None:
    """Find a DataFrame column ignoring spaces, underscores, and case."""
    if frame is None or frame.empty:
        lowered: dict[str, str] = {}
    else:
        lowered = {
            str(col).lower().replace(" ", "").replace("_", ""): col
            for col in frame.columns
        }
    for candidate in candidates:
        key = candidate.lower().replace(" ", "").replace("_", "")
        if key in lowered:
            return lowered[key]
    return None


def _first_present(row: pd.Series, *candidates: str) -> Any:
    """Return the first matching cell on a row, ignoring spaces and case."""
    lowered = {
        str(col).lower().replace(" ", "").replace("_", ""): col for col in row.index
    }
    for candidate in candidates:
        key = candidate.lower().replace(" ", "").replace("_", "")
        if key in lowered:
            return row[lowered[key]]
    return None


def _as_optional_int(value: Any) -> int | None:
    """Coerce Spark/pandas/formatted-string values to int, or None if missing."""
    number = _as_optional_float(value)
    if number is None:
        return None
    return int(number)


def _as_optional_float(value: Any) -> float | None:
    """Coerce numeric cells, including '1,234' and '12.3%' strings."""
    if value is None or isinstance(value, bool):
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "as_py"):
        value = value.as_py()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    text = str(value).strip().replace(",", "").replace(" ", "")
    if not text or text.lower() in {"nan", "none", "null", "-", "n/a"}:
        return None
    if text.endswith("%"):
        text = text[:-1]
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def _as_optional_bool(value: Any) -> bool | None:
    """Coerce Is Resident / Hidden flags; None if missing."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"true", "1", "yes", "y"}:
        return True
    if text in {"false", "0", "no", "n"}:
        return False
    return None


def _as_frame(value: Any) -> pd.DataFrame:
    """Accept a DataFrame or the {data: DataFrame} wrapper used internally."""
    if isinstance(value, pd.DataFrame):
        return value
    if isinstance(value, dict) and "data" in value:
        inner = value.get("data")
        if isinstance(inner, pd.DataFrame):
            return inner
        if isinstance(inner, list):
            return pd.DataFrame(inner)
    if isinstance(value, list):
        return pd.DataFrame(value)
    return pd.DataFrame()


def _section(result: dict[str, Any] | None, kind: str) -> pd.DataFrame:
    """Pick a vertipaq_analyzer section by stable aliases (version-tolerant)."""
    if not isinstance(result, dict) or not result:
        return pd.DataFrame()
    lowered = {str(key).lower().replace(" ", ""): key for key in result}
    for alias in _SECTION_ALIASES.get(kind, ()):
        key = lowered.get(alias.lower().replace(" ", ""))
        if key is not None:
            return _as_frame(result[key])
    return pd.DataFrame()


def _type_token(value: Any) -> str:
    """Normalise TOM/pandas type names to a lowercase token."""
    name = _enum_name(value)
    return "" if name is None else name.strip().lower().replace(" ", "")


def _is_text_type(data_type: str | None) -> bool:
    """True for String / text-like VertiPaq data types."""
    token = _type_token(data_type)
    return token in _TEXT_TYPES or "string" in token or "text" in token


def _is_datetime_type(data_type: str | None) -> bool:
    """True for DateTime / Date / Time types."""
    token = _type_token(data_type)
    return token in _DATETIME_TYPES or "date" in token or token == "time"


def _is_calculated_type(column_type: str | None) -> bool:
    """True for calculated columns (not calculated tables' row number)."""
    token = _type_token(column_type)
    return token in _CALCULATED_TYPES or token.startswith("calculated")


def _is_rownumber(column_type: str | None, column_name: str | None) -> bool:
    """Skip VertiPaq RowNumber helper columns."""
    token = _type_token(column_type)
    name = str(column_name or "")
    return token in _ROWNUMBER_TYPES or name.startswith("RowNumber-") or name.startswith("RowNumber_")


def _storage_mode_label(value: Any) -> str | None:
    """Map partition/default mode to Import / Direct Lake / DirectQuery / …"""
    token = _type_token(value)
    if not token:
        return None
    return _MODE_LABELS.get(token, _enum_name(value))


def _join_notes(*parts: Any) -> str | None:
    """Join unique non-empty note fragments with '; '."""
    items: list[str] = []
    for part in parts:
        if part is None:
            continue
        text = str(part).strip()
        if text and text not in items:
            items.append(text)
    return "; ".join(items) if items else None


def _is_missing_number(value: Any) -> bool:
    """True for None / NaN so 0 is never used as a missing-cardinality sentinel."""
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _strip_dax_column_name(name: Any) -> str:
    """Drop INFO.* square brackets from evaluate_dax column names."""
    text = str(name or "").strip()
    if len(text) >= 2 and text.startswith("[") and text.endswith("]"):
        return text[1:-1]
    return text


def _rename_storage_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Copy a DMV/INFO frame with bracket-free column names."""
    if frame is None or not isinstance(frame, pd.DataFrame) or frame.empty:
        return pd.DataFrame()
    renamed = frame.copy()
    renamed.columns = [_strip_dax_column_name(col) for col in renamed.columns]
    return renamed


def _parse_hierarchy_table_id(table_id: Any) -> tuple[str | None, str | None]:
    """Split ``H$<table>$<column_id>`` used by DISCOVER_STORAGE_TABLES."""
    text = str(table_id or "").strip()
    if len(text) < 4 or text[:2].upper() != "H$":
        return None, None
    rest = text[2:]
    sep = rest.rfind("$")
    if sep < 0:
        return None, None
    table_part = rest[:sep].strip()
    column_id = rest[sep + 1 :].strip()
    if not table_part or not column_id:
        return None, None
    return table_part, column_id


def _evaluate_dax_first_success(
    dataset: str,
    workspace: str,
    queries: tuple[str, ...],
) -> pd.DataFrame:
    """Run evaluate_dax queries in order; return the first non-raising result."""
    last_error: Exception | None = None
    for dax_string in queries:
        try:
            frame = fabric.evaluate_dax(
                dataset=dataset, workspace=workspace, dax_string=dax_string
            )
            return _as_frame(frame)
        except Exception as exc:
            last_error = exc
    if last_error is not None:
        print(f"  Storage-table DMV/INFO query failed: {last_error}")
    return pd.DataFrame()


def format_bytes(num: int | float | None) -> str:
    """Human-readable byte size for the printed summary."""
    if num is None:
        return "n/a"
    value = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(value) < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.1f} TB"


def empty_column_report() -> pd.DataFrame:
    """Empty column result with the stable output schema."""
    return pd.DataFrame(columns=COLUMN_RESULT_COLUMNS)


def empty_model_overview() -> pd.DataFrame:
    """Empty model-overview result with the stable output schema."""
    return pd.DataFrame(columns=MODEL_OVERVIEW_COLUMNS)


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------


def resolve_workspace_targets(config: AnalysisConfig) -> list[tuple[str, str]]:
    """Return (workspace_name, workspace_id) pairs to scan."""
    targets: list[tuple[str, str]] = []
    names = config.workspaces or (None,)
    for workspace in names:
        try:
            workspace_name, workspace_id = fabric.resolve_workspace_name_and_id(workspace)
            targets.append((str(workspace_name), str(workspace_id)))
        except Exception as exc:
            label = workspace or "(notebook workspace)"
            print(f"Could not resolve workspace {label}: {exc}")
            if not config.continue_on_error:
                raise
    return targets


def list_workspace_models(workspace: str) -> pd.DataFrame:
    """List semantic models via REST so discovery stays read-only.

    ``fabric.list_datasets(mode='xmla')`` requires ReadWrite on each model.
    REST listing is sufficient for discovery; VertiPaq still needs XMLA read.
    """
    try:
        return fabric.list_datasets(workspace=workspace, mode="rest")
    except TypeError:
        return fabric.list_datasets(workspace=workspace)


def _iter_model_refs(models: pd.DataFrame) -> list[tuple[str, str]]:
    """Yield (model_name, model_id) from a list_datasets DataFrame."""
    if models is None or models.empty:
        return []
    name_col = _pick_column(models, "Dataset Name", "Name", "Display Name")
    id_col = _pick_column(models, "Dataset Id", "Dataset ID", "Id")
    if name_col is None or id_col is None:
        print(f"Unexpected list_datasets columns: {list(models.columns)}")
        return []
    refs: list[tuple[str, str]] = []
    for _, row in models.iterrows():
        name = row[name_col]
        model_id = row[id_col]
        if pd.isna(name) or pd.isna(model_id):
            continue
        refs.append((str(name), str(model_id)))
    return refs


def _is_included(model_name: str, config: AnalysisConfig) -> bool:
    """Apply include/exclude name filters (case-insensitive)."""
    name = _normalize_name(model_name)
    if config.include_models:
        allowed = {_normalize_name(item) for item in config.include_models}
        if name not in allowed:
            return False
    if config.exclude_models:
        blocked = {_normalize_name(item) for item in config.exclude_models}
        if name in blocked:
            return False
    return True


# ---------------------------------------------------------------------------
# VertiPaq Analyzer (read-only)
# ---------------------------------------------------------------------------


def call_vertipaq_analyzer(
    dataset: str,
    workspace: str,
    *,
    read_stats_from_data: bool = False,
) -> dict[str, Any]:
    """Run ``sempy_labs.vertipaq_analyzer`` with no export and no model writes.

    Always passes ``export=None``. When the installed semantic-link-labs build
    supports ``visualize`` (0.19.0 / current GitHub), it is set to False so a
    multi-model loop does not render the HTML widget once per model.
    ``read_stats_from_data`` stays False unless the caller opts in
    (can page Direct Lake columns into memory; run off-peak).
    """
    kwargs: dict[str, Any] = {
        "dataset": dataset,
        "workspace": workspace,
        "export": None,
        "read_stats_from_data": bool(read_stats_from_data),
    }
    try:
        params = inspect.signature(labs.vertipaq_analyzer).parameters
        if "visualize" in params:
            kwargs["visualize"] = False
    except (TypeError, ValueError):
        pass
    try:
        result = labs.vertipaq_analyzer(**kwargs)
    except TypeError:
        kwargs.pop("visualize", None)
        result = labs.vertipaq_analyzer(**kwargs)
    if result is None:
        return {}
    if not isinstance(result, dict):
        raise TypeError(
            f"vertipaq_analyzer returned {type(result).__name__}, expected dict"
        )
    return result


def _storage_mode_from_partitions(partitions: pd.DataFrame) -> str | None:
    """Derive Import / Direct Lake / mixed from the Partitions frame."""
    if partitions is None or partitions.empty:
        return None
    mode_col = _pick_column(partitions, "Mode", "Partition Mode", "Query Mode")
    if mode_col is None:
        return None
    labels: list[str] = []
    for raw in partitions[mode_col].tolist():
        label = _storage_mode_label(raw)
        if label and label not in labels:
            labels.append(label)
    if not labels:
        return None
    if len(labels) == 1:
        return labels[0]
    return "Mixed (" + ", ".join(labels) + ")"


def _table_type_lookup(tables: pd.DataFrame) -> dict[str, str | None]:
    """Map normalised table name -> VertiPaq Tables ``Type``."""
    lookup: dict[str, str | None] = {}
    if tables is None or tables.empty:
        return lookup
    name_col = _pick_column(tables, "Table Name", "Name")
    if name_col is None:
        return lookup
    type_col = _pick_column(tables, "Type", "Table Type")
    for _, row in tables.iterrows():
        name = _normalize_name(row[name_col])
        if not name:
            continue
        lookup[name] = None if type_col is None else _enum_name(row[type_col])
    return lookup


def _table_mode_lookup(partitions: pd.DataFrame) -> dict[str, str | None]:
    """Map normalised table name -> partition storage-mode label."""
    lookup: dict[str, list[str]] = {}
    if partitions is None or partitions.empty:
        return {}
    name_col = _pick_column(partitions, "Table Name", "Table", "Name")
    mode_col = _pick_column(partitions, "Mode", "Partition Mode", "Query Mode")
    if name_col is None or mode_col is None:
        return {}
    for _, row in partitions.iterrows():
        name = _normalize_name(row[name_col])
        label = _storage_mode_label(row[mode_col])
        if not name or not label:
            continue
        modes = lookup.setdefault(name, [])
        if label not in modes:
            modes.append(label)
    out: dict[str, str | None] = {}
    for name, modes in lookup.items():
        if len(modes) == 1:
            out[name] = modes[0]
        else:
            out[name] = "Mixed (" + ", ".join(modes) + ")"
    return out


def _is_virtual_or_calculated_table(table_type: str | None) -> bool:
    """True for calculation groups, calculated tables, and field parameters."""
    token = _type_token(table_type)
    if not token:
        return False
    if "calculationgroup" in token:
        return True
    if "calculatedtable" in token or token == "calculated":
        return True
    if "fieldparameter" in token:
        return True
    return False


def is_direct_lake_storage_table(
    table_type: str | None,
    table_mode: str | None,
) -> bool:
    """True when the table is a Direct Lake data table (not calc/import/virtual)."""
    if _is_virtual_or_calculated_table(table_type):
        return False
    if table_mode is None:
        return False
    return "direct lake" in str(table_mode).lower()


def should_emit_not_resident_note(
    *,
    table_type: str | None,
    table_mode: str | None,
    is_resident: bool | None,
    total_size: int | None,
) -> bool:
    """True only for a Direct Lake data column that is not paged in and has no size.

    Calculation groups, calculated tables, field parameters, and Import tables
    in mixed models are excluded. A non-zero VertiPaq size means the column is
    in memory, so the note is not applied even if ``Is Resident`` is False.
    """
    if is_resident is not False:
        return False
    if total_size is not None and total_size > 0:
        return False
    return is_direct_lake_storage_table(table_type, table_mode)


def _model_summary_size(model_df: pd.DataFrame) -> tuple[int | None, int | None, int | None, str | None]:
    """Return (total_size, table_count, column_count, default_mode) from Model Summary."""
    if model_df is None or model_df.empty:
        return None, None, None, None
    row = model_df.iloc[0]
    total = _as_optional_int(_first_present(row, "Total Size", "Dataset Size", "Model Size"))
    tables = _as_optional_int(_first_present(row, "Table Count", "Tables"))
    columns = _as_optional_int(_first_present(row, "Column Count", "Columns"))
    default_mode = _storage_mode_label(_first_present(row, "Default Mode", "DefaultMode"))
    return total, tables, columns, default_mode


def _sum_size_column(frame: pd.DataFrame, *candidates: str) -> int | None:
    """Sum a size column when at least one numeric cell is present."""
    if frame is None or frame.empty:
        return None
    size_col = _pick_column(frame, *candidates)
    if size_col is None:
        return None
    total = 0.0
    seen = False
    for value in frame[size_col].tolist():
        number = _as_optional_float(value)
        if number is None:
            continue
        seen = True
        total += number
    if not seen:
        return None
    return int(total)


def resolve_model_size(
    *,
    model_df: pd.DataFrame,
    columns_df: pd.DataFrame,
    tables_df: pd.DataFrame,
    dataset: str,
    workspace: str,
) -> tuple[int | None, str | None]:
    """Pick one model-size figure and label its origin.

    Preference matches VertiPaq Analyzer: Model Summary ``Total Size`` (sum of
    table data + dictionary + hierarchy + relationship + user-hierarchy
    sizes), then the Tables frame, then the sum of Columns ``Total Size``
    (data + dictionary + hierarchy only), then ``get_semantic_model_size``.
    A zero Model Summary is treated as missing so a populated column sum is
    not hidden behind a cold/empty sentinel.
    """
    summary_size, _, _, _ = _model_summary_size(model_df)
    if summary_size is not None and summary_size > 0:
        return summary_size, "model_summary"
    table_sum = _sum_size_column(tables_df, "Total Size", "TotalSize")
    if table_sum is not None and table_sum > 0:
        return table_sum, "tables_total_size"
    column_sum = _sum_size_column(columns_df, "Total Size", "TotalSize")
    if column_sum is not None and column_sum > 0:
        return column_sum, "columns_total_size"
    try:
        fallback = _as_optional_int(
            labs.get_semantic_model_size(dataset=dataset, workspace=workspace)
        )
    except Exception as exc:
        print(f"  get_semantic_model_size failed: {exc}")
        fallback = None
    if fallback is not None and fallback > 0:
        return fallback, "get_semantic_model_size"
    if summary_size == 0:
        return 0, "model_summary"
    if table_sum == 0:
        return 0, "tables_total_size"
    if column_sum == 0:
        return 0, "columns_total_size"
    if fallback == 0:
        return 0, "get_semantic_model_size"
    return None, None


def _cardinality_lookup_from_storage_frames(
    columns_frame: pd.DataFrame,
    hierarchy_frame: pd.DataFrame,
) -> dict[tuple[str, str], int]:
    """Map (table, column) -> cardinality from storage-table DMV/INFO frames.

    Native ``COLUMN_CARDINALITY`` is used when present and > 0. Otherwise
    SQLBI's H$ hierarchy formula is applied: ``ROWS_COUNT - 3``. Rows with
    ``ROWS_COUNT < 3`` (typical for Direct Lake columns that are not in
    memory) are omitted so callers can store NaN instead of 0.
    """
    lookup: dict[tuple[str, str], int] = {}
    cols = _rename_storage_frame(columns_frame)
    hier = _rename_storage_frame(hierarchy_frame)
    id_to_attr: dict[tuple[str, str], set[str]] = {}

    if not cols.empty:
        table_col = _pick_column(cols, "DIMENSION_NAME", "Table Name", "TABLE_NAME")
        attr_col = _pick_column(cols, "ATTRIBUTE_NAME", "Column Name", "COLUMN_NAME")
        id_col = _pick_column(cols, "COLUMN_ID")
        native_card_col = _pick_column(
            cols, "COLUMN_CARDINALITY", "Cardinality", "CARDINALITY"
        )
        if table_col is not None and attr_col is not None:
            for _, row in cols.iterrows():
                table = _normalize_name(row[table_col])
                attr = _normalize_name(row[attr_col])
                if not table or not attr:
                    continue
                if native_card_col is not None:
                    native = _as_optional_int(row[native_card_col])
                    if native is not None and native > 0:
                        lookup[(table, attr)] = native
                if id_col is not None:
                    column_id = str(row[id_col] or "").strip()
                    if column_id:
                        id_to_attr.setdefault(
                            (table, _normalize_name(column_id)), set()
                        ).add(attr)

    if hier.empty:
        return lookup

    dim_col = _pick_column(hier, "DIMENSION_NAME", "Table Name", "TABLE_NAME")
    tid_col = _pick_column(hier, "TABLE_ID", "COLUMN_HIERARCHY_ID")
    rows_col = _pick_column(hier, "ROWS_COUNT", "Rows Count")
    if tid_col is None or rows_col is None:
        return lookup

    for _, row in hier.iterrows():
        parsed_table, column_id = _parse_hierarchy_table_id(row[tid_col])
        table = _normalize_name(
            row[dim_col] if dim_col is not None else parsed_table
        ) or _normalize_name(parsed_table)
        rows_count = _as_optional_int(row[rows_col])
        if not table or not column_id or rows_count is None:
            continue
        if rows_count < _HIERARCHY_CARDINALITY_OFFSET:
            continue
        card = int(rows_count) - _HIERARCHY_CARDINALITY_OFFSET
        if card <= 0:
            continue
        names = {_normalize_name(column_id)}
        names.update(id_to_attr.get((table, _normalize_name(column_id)), set()))
        for attr in names:
            if not attr:
                continue
            key = (table, attr)
            previous = lookup.get(key)
            if previous is None or card > previous:
                lookup[key] = card
    return lookup


def fetch_storage_cardinality_lookup(
    dataset: str,
    workspace: str,
) -> dict[tuple[str, str], int]:
    """Read-only cardinality from storage-table DMVs / INFO functions.

    Does not run DISTINCTCOUNT and does not page Direct Lake columns in.
    """
    try:
        columns_frame = _evaluate_dax_first_success(
            dataset, workspace, _STORAGE_COLUMNS_QUERIES
        )
        hierarchy_frame = _evaluate_dax_first_success(
            dataset, workspace, _STORAGE_HIERARCHY_QUERIES
        )
        return _cardinality_lookup_from_storage_frames(columns_frame, hierarchy_frame)
    except Exception as exc:
        print(f"  Storage-table cardinality fallback failed: {exc}")
        return {}


def effective_cardinality(
    analyzer_value: Any,
    dmv_value: int | None,
    *,
    read_stats_from_data: bool,
) -> float:
    """Return a positive cardinality, or NaN when the value is unknown.

    ``vertipaq_analyzer`` (0.19.0 and GitHub main) copies
    ``list_columns(extended=True)['Column Cardinality']`` through
    ``cast_to_type(..., 'int')``, which turns missing stats into **0**. That
    0 is only replaced when ``read_stats_from_data=True`` (DAX DISTINCTCOUNT
    or Spark/SQL distinct — and DAX can page Direct Lake columns in). A
    stored 0 is therefore not treated as a real distinct count.
    """
    analyzer = _as_optional_int(analyzer_value)
    if read_stats_from_data and analyzer is not None and analyzer > 0:
        return float(analyzer)
    if dmv_value is not None and dmv_value > 0:
        return float(dmv_value)
    if analyzer is not None and analyzer > 0:
        return float(analyzer)
    return float("nan")


def _table_row_counts(tables: pd.DataFrame) -> dict[str, int | None]:
    """Map normalised table name -> row count from the Tables frame."""
    lookup: dict[str, int | None] = {}
    if tables is None or tables.empty:
        return lookup
    name_col = _pick_column(tables, "Table Name", "Name")
    if name_col is None:
        return lookup
    rows_col = _pick_column(tables, "Row Count", "Rows", "RowCount")
    for _, row in tables.iterrows():
        name = _normalize_name(row[name_col])
        if not name:
            continue
        lookup[name] = None if rows_col is None else _as_optional_int(row[rows_col])
    return lookup


def _parse_dax_object(value: Any) -> tuple[str, str] | None:
    """Parse ``'Table'[Column]`` used by VertiPaq relationship rows."""
    text = str(value or "").strip()
    match = _DAX_OBJECT_RE.match(text)
    if not match:
        return None
    return match.group(1), match.group(2)


def _relationship_columns(relationships: pd.DataFrame) -> set[tuple[str, str]]:
    """Set of (table, column) used on either side of a relationship."""
    used: set[tuple[str, str]] = set()
    if relationships is None or relationships.empty:
        return used
    from_col = _pick_column(relationships, "From Object", "FromObject")
    to_col = _pick_column(relationships, "To Object", "ToObject")
    for _, row in relationships.iterrows():
        for cell in (
            None if from_col is None else row[from_col],
            None if to_col is None else row[to_col],
        ):
            parsed = _parse_dax_object(cell)
            if parsed is None:
                continue
            used.add((_normalize_name(parsed[0]), _normalize_name(parsed[1])))
    return used


@dataclass
class ColumnUsage:
    """Read-only TOM extras that VertiPaq Analyzer does not put on Columns."""

    is_hidden: bool | None = None
    used_in_relationship: bool = False
    used_in_hierarchy: bool = False


def _column_usage_from_tom(
    dataset: str,
    workspace: str,
    relationships: pd.DataFrame,
) -> dict[tuple[str, str], ColumnUsage]:
    """Hidden + relationship/hierarchy usage via read-only TOM.

    VertiPaq Analyzer's Columns frame has no Hidden flag, and its Hierarchies
    frame has no level column names. Relationships are also taken from the
    VertiPaq frame so usage still works if TOM is unavailable.
    """
    usage: dict[tuple[str, str], ColumnUsage] = {}
    rel_from_vpx = _relationship_columns(relationships)

    try:
        with connect_semantic_model(
            dataset=dataset, workspace=workspace, readonly=True
        ) as tom:
            rel_cols = set(rel_from_vpx)
            for rel in tom.model.Relationships:
                try:
                    rel_cols.add(
                        (
                            _normalize_name(rel.FromTable.Name),
                            _normalize_name(rel.FromColumn.Name),
                        )
                    )
                    rel_cols.add(
                        (
                            _normalize_name(rel.ToTable.Name),
                            _normalize_name(rel.ToColumn.Name),
                        )
                    )
                except Exception:
                    continue
            hier_cols: set[tuple[str, str]] = set()
            for table in tom.model.Tables:
                table_name = str(table.Name)
                try:
                    hierarchies = list(table.Hierarchies)
                except Exception:
                    hierarchies = []
                for hierarchy in hierarchies:
                    try:
                        levels = list(hierarchy.Levels)
                    except Exception:
                        continue
                    for level in levels:
                        column = getattr(level, "Column", None)
                        if column is None:
                            continue
                        hier_cols.add(
                            (
                                _normalize_name(table_name),
                                _normalize_name(getattr(column, "Name", "")),
                            )
                        )
            for table in tom.model.Tables:
                table_name = str(table.Name)
                try:
                    columns = list(table.Columns)
                except Exception:
                    continue
                for column in columns:
                    key = (_normalize_name(table_name), _normalize_name(column.Name))
                    hidden = None
                    try:
                        hidden = bool(column.IsHidden)
                    except Exception:
                        hidden = None
                    usage[key] = ColumnUsage(
                        is_hidden=hidden,
                        used_in_relationship=key in rel_cols,
                        used_in_hierarchy=key in hier_cols,
                    )
    except Exception as exc:
        print(f"  Read-only TOM usage lookup failed: {exc}")
        for key in rel_from_vpx:
            usage[key] = ColumnUsage(
                is_hidden=None,
                used_in_relationship=True,
                used_in_hierarchy=False,
            )
        _fill_hidden_from_list_columns(dataset, workspace, usage)

    return usage


def _fill_hidden_from_list_columns(
    dataset: str,
    workspace: str,
    usage: dict[tuple[str, str], ColumnUsage],
) -> None:
    """Fallback Hidden flag from ``fabric.list_columns`` when TOM is unavailable."""
    try:
        frame = fabric.list_columns(dataset=dataset, workspace=workspace)
    except Exception as exc:
        print(f"  list_columns fallback for Hidden failed: {exc}")
        return
    if frame is None or frame.empty:
        return
    table_col = _pick_column(frame, "Table Name", "Table")
    column_col = _pick_column(frame, "Column Name", "Column")
    hidden_col = _pick_column(frame, "Hidden", "Is Hidden", "IsHidden")
    if table_col is None or column_col is None or hidden_col is None:
        return
    for _, row in frame.iterrows():
        key = (_normalize_name(row[table_col]), _normalize_name(row[column_col]))
        hidden = _as_optional_bool(row[hidden_col])
        current = usage.get(key) or ColumnUsage()
        if current.is_hidden is None:
            current.is_hidden = hidden
            usage[key] = current


def _looks_like_guid_or_key_name(column_name: str) -> bool:
    """True when the column name looks like a GUID, UUID, or generic key."""
    name = str(column_name or "").strip()
    if not name:
        return False
    if _GUID_NAME_RE.search(name):
        return True
    compact = name.replace(" ", "")
    if _KEY_NAME_RE.search(compact):
        return True
    return _UUID_VALUE_RE.match(name) is not None


def build_hints(
    *,
    column_name: str,
    column_type: str | None,
    data_type: str | None,
    cardinality: int | None,
    total_size: int | None,
    dictionary_size: int | None,
    pct_of_model: float | None,
    table_row_count: int | None,
    is_resident: bool | None,
    is_hidden: bool | None,
    used_in_relationship: bool,
    used_in_hierarchy: bool,
    config: AnalysisConfig,
) -> tuple[list[str], str | None]:
    """Return (hint_codes, combined recommendation text). Rule-based only.

    Cardinality-dependent hints are skipped when ``cardinality`` is None or
    NaN (unknown). A stored 0 is not a distinct-count; callers must pass
    NaN/None instead of 0 when the value is unknown.
    """
    codes: list[str] = []
    # Non-resident Direct Lake columns do not have meaningful VertiPaq sizes.
    size_trustworthy = is_resident is not False
    large_enough = (
        size_trustworthy
        and pct_of_model is not None
        and pct_of_model >= config.min_model_share_pct
        and (total_size or 0) > 0
    )
    card_known = not _is_missing_number(cardinality)
    high_card = card_known and cardinality >= config.cardinality_threshold

    if (
        size_trustworthy
        and _is_text_type(data_type)
        and high_card
        and _looks_like_guid_or_key_name(column_name)
    ):
        codes.append("HIGH_CARDINALITY_TEXT_KEY")

    if size_trustworthy and _is_datetime_type(data_type):
        ratio_hit = False
        if (
            card_known
            and table_row_count
            and table_row_count > 0
            and cardinality >= config.datetime_min_cardinality
        ):
            ratio_hit = (cardinality / table_row_count) >= config.datetime_cardinality_ratio
        if high_card or ratio_hit:
            codes.append("DATETIME_PRECISION")

    dict_share = None
    if size_trustworthy and dictionary_size is not None and total_size:
        dict_share = (float(dictionary_size) / float(total_size)) * 100.0
    if (
        large_enough
        and dict_share is not None
        and dict_share >= config.dictionary_share_pct
        and _is_text_type(data_type)
        and (high_card or (card_known and cardinality >= 50_000))
    ):
        codes.append("LARGE_DICTIONARY")

    if (
        large_enough
        and is_hidden is True
        and not used_in_relationship
        and not used_in_hierarchy
    ):
        codes.append("HIDDEN_CANDIDATE_REVIEW")

    if large_enough and _is_calculated_type(column_type):
        codes.append("LARGE_CALCULATED_COLUMN")

    if not codes:
        return [], None
    texts = [HINT_TEXT[code] for code in codes if code in HINT_TEXT]
    return codes, " ".join(texts)


def _error_column_row(
    *,
    workspace_name: str,
    workspace_id: str,
    model_name: str | None,
    model_id: str | None,
    error_message: str,
    checked_at: datetime,
) -> dict[str, Any]:
    """Placeholder column row so a failed model still appears in the tidy frame."""
    row = {column: None for column in COLUMN_RESULT_COLUMNS}
    row.update(
        {
            "workspace_name": workspace_name,
            "workspace_id": workspace_id,
            "model_name": model_name,
            "model_id": model_id,
            "error_message": error_message,
            "note": error_message,
            "checked_at_utc": checked_at,
        }
    )
    return row


def _error_model_row(
    *,
    workspace_name: str,
    workspace_id: str,
    model_name: str | None,
    model_id: str | None,
    error_message: str,
    checked_at: datetime,
) -> dict[str, Any]:
    """One overview row for a workspace/model failure (other models still run)."""
    row = {column: None for column in MODEL_OVERVIEW_COLUMNS}
    row.update(
        {
            "workspace_name": workspace_name,
            "workspace_id": workspace_id,
            "model_name": model_name,
            "model_id": model_id,
            "error_message": error_message,
            "note": error_message,
            "checked_at_utc": checked_at,
        }
    )
    return row


def inspect_model(
    *,
    workspace_name: str,
    workspace_id: str,
    model_name: str,
    model_id: str,
    config: AnalysisConfig,
    checked_at: datetime,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Run read-only VertiPaq Analyzer on one model and return column rows + overview."""
    result = call_vertipaq_analyzer(
        model_id,
        workspace_id,
        read_stats_from_data=config.read_stats_from_data,
    )
    columns_df = _section(result, "columns")
    tables_df = _section(result, "tables")
    partitions_df = _section(result, "partitions")
    model_df = _section(result, "model")
    relationships_df = _section(result, "relationships")

    storage_mode = _storage_mode_from_partitions(partitions_df)
    _, table_count, column_count, default_mode = _model_summary_size(model_df)
    if storage_mode is None:
        storage_mode = default_mode

    is_direct_lake = storage_mode is not None and "direct lake" in storage_mode.lower()
    model_note = DIRECT_LAKE_NOTE if is_direct_lake else None

    total_size, size_source = resolve_model_size(
        model_df=model_df,
        columns_df=columns_df,
        tables_df=tables_df,
        dataset=model_id,
        workspace=workspace_id,
    )

    usage = _column_usage_from_tom(model_id, workspace_id, relationships_df)
    row_counts = _table_row_counts(tables_df)
    table_types = _table_type_lookup(tables_df)
    table_modes = _table_mode_lookup(partitions_df)

    rows: list[dict[str, Any]] = []
    resident_count = 0
    non_resident_count = 0
    hint_count = 0

    if columns_df is None or columns_df.empty:
        overview = {
            "workspace_name": workspace_name,
            "workspace_id": workspace_id,
            "model_name": model_name,
            "model_id": model_id,
            "storage_mode": storage_mode,
            "total_size_bytes": total_size,
            "size_source": size_source,
            "table_count": table_count,
            "column_count": column_count,
            "resident_column_count": None,
            "non_resident_column_count": None,
            "columns_with_hints": 0,
            "error_message": None,
            "note": _join_notes(model_note, "vertipaq_analyzer returned no Columns frame"),
            "checked_at_utc": checked_at,
        }
        return rows, overview

    cardinality_lookup = fetch_storage_cardinality_lookup(model_id, workspace_id)

    for _, raw in columns_df.iterrows():
        table_name = _first_present(raw, "Table Name", "Table")
        column_name = _first_present(raw, "Column Name", "Column")
        if table_name is None or column_name is None:
            continue
        table_name = str(table_name)
        column_name = str(column_name)
        column_type = _enum_name(_first_present(raw, "Type", "Column Type"))
        if _is_rownumber(column_type, column_name):
            continue

        data_type = _enum_name(_first_present(raw, "Data Type", "DataType"))
        analyzer_card = _first_present(raw, "Cardinality", "Column Cardinality")
        col_total = _as_optional_int(_first_present(raw, "Total Size", "TotalSize"))
        dict_size = _as_optional_int(_first_present(raw, "Dictionary Size", "DictionarySize"))
        data_size = _as_optional_int(_first_present(raw, "Data Size", "DataSize"))
        hier_size = _as_optional_int(_first_present(raw, "Hierarchy Size", "HierarchySize"))
        pct_table = _as_optional_float(_first_present(raw, "% Table", "Percent Table", "Pct Table"))
        pct_model = _as_optional_float(_first_present(raw, "% DB", "% Model", "Percent DB", "Pct DB"))
        encoding = _enum_name(_first_present(raw, "Encoding", "Encoding Hint"))
        is_resident = _as_optional_bool(_first_present(raw, "Is Resident", "IsResident", "Resident"))
        dmv_card = cardinality_lookup.get(
            (_normalize_name(table_name), _normalize_name(column_name))
        )
        cardinality = effective_cardinality(
            analyzer_card,
            dmv_card,
            read_stats_from_data=config.read_stats_from_data,
        )
        cardinality_unknown = _is_missing_number(cardinality)

        table_key = _normalize_name(table_name)
        table_type = table_types.get(table_key)
        table_mode = table_modes.get(table_key)
        table_is_dl = is_direct_lake_storage_table(table_type, table_mode)
        not_resident = should_emit_not_resident_note(
            table_type=table_type,
            table_mode=table_mode,
            is_resident=is_resident,
            total_size=col_total,
        )
        if table_is_dl and is_resident is False:
            non_resident_count += 1
        else:
            resident_count += 1

        if col_total is not None and total_size:
            pct_model = round((float(col_total) / float(total_size)) * 100.0, 2)

        key = (_normalize_name(table_name), _normalize_name(column_name))
        extra = usage.get(key) or ColumnUsage()
        table_rows = row_counts.get(_normalize_name(table_name))
        dict_share = None
        if dict_size is not None and col_total:
            dict_share = round((float(dict_size) / float(col_total)) * 100.0, 2)

        codes, recommendation = build_hints(
            column_name=column_name,
            column_type=column_type,
            data_type=data_type,
            cardinality=None if cardinality_unknown else cardinality,
            total_size=col_total,
            dictionary_size=dict_size,
            pct_of_model=pct_model,
            table_row_count=table_rows,
            is_resident=is_resident,
            is_hidden=extra.is_hidden,
            used_in_relationship=bool(extra.used_in_relationship),
            used_in_hierarchy=bool(extra.used_in_hierarchy),
            config=config,
        )
        if codes:
            hint_count += 1

        col_note = None
        if not_resident:
            col_note = NOT_RESIDENT_NOTE
        if cardinality_unknown:
            col_note = _join_notes(col_note, CARDINALITY_UNKNOWN_NOTE)

        rows.append(
            {
                "workspace_name": workspace_name,
                "workspace_id": workspace_id,
                "model_name": model_name,
                "model_id": model_id,
                "storage_mode": storage_mode,
                "table_name": table_name,
                "column_name": column_name,
                "column_type": column_type,
                "data_type": data_type,
                "cardinality": cardinality,
                "total_size_bytes": col_total,
                "size_source": size_source,
                "dictionary_size_bytes": dict_size,
                "data_size_bytes": data_size,
                "hierarchy_size_bytes": hier_size,
                "pct_of_table": pct_table,
                "pct_of_model": pct_model,
                "encoding": encoding,
                "is_resident": is_resident,
                "is_hidden": extra.is_hidden,
                "used_in_relationship": extra.used_in_relationship,
                "used_in_hierarchy": extra.used_in_hierarchy,
                "table_row_count": table_rows,
                "dictionary_share_pct": dict_share,
                "hint_codes": "; ".join(codes) if codes else None,
                "recommendation": recommendation,
                "note": col_note,
                "error_message": None,
                "checked_at_utc": checked_at,
            }
        )

    if table_count is None:
        table_count = (
            pd.Series([row["table_name"] for row in rows]).nunique() if rows else None
        )
    if column_count is None:
        column_count = len(rows)

    overview = {
        "workspace_name": workspace_name,
        "workspace_id": workspace_id,
        "model_name": model_name,
        "model_id": model_id,
        "storage_mode": storage_mode,
        "total_size_bytes": total_size,
        "size_source": size_source,
        "table_count": table_count,
        "column_count": column_count,
        "resident_column_count": resident_count,
        "non_resident_column_count": non_resident_count,
        "columns_with_hints": hint_count,
        "error_message": None,
        "note": model_note,
        "checked_at_utc": checked_at,
    }
    return rows, overview


# ---------------------------------------------------------------------------
# Summary / optional Lakehouse write
# ---------------------------------------------------------------------------


def _show_frame(frame: pd.DataFrame, columns: list[str]) -> None:
    """Display a DataFrame in a Fabric notebook, or print if display is missing."""
    present = [col for col in columns if col in frame.columns]
    view = frame[present] if present else frame
    try:
        display(view)  # noqa: F821  Fabric notebook builtin
    except NameError:
        print(view.to_string(index=False))


def print_summary(
    column_df: pd.DataFrame,
    model_overview_df: pd.DataFrame,
    top_columns_df: pd.DataFrame,
    *,
    top_n: int,
) -> None:
    """Print (a) model size ranking, (b) top-N columns with hints, Direct Lake note."""
    print("\n=== VertiPaq memory analysis (multi-model) ===")
    if model_overview_df.empty and column_df.empty:
        print("No semantic models were analysed.")
        return

    ok_models = model_overview_df[model_overview_df["error_message"].isna()]
    err_models = model_overview_df[model_overview_df["error_message"].notna()]
    print(
        f"Workspaces: {model_overview_df['workspace_name'].nunique()} | "
        f"Models: {len(ok_models)} analysed, {len(err_models)} skipped/failed | "
        f"Columns: {int((column_df['error_message'].isna()).sum()) if not column_df.empty else 0}"
    )
    hinted = (
        int(column_df["hint_codes"].notna().sum())
        if not column_df.empty and "hint_codes" in column_df.columns
        else 0
    )
    print(f"Columns with at least one savings hint: {hinted}")
    if not column_df.empty and "cardinality" in column_df.columns:
        unknown_card = int(column_df["cardinality"].isna().sum())
        if unknown_card:
            print(
                f"Columns with unknown cardinality: {unknown_card} "
                "(set read_stats_from_data=True to compute them; "
                "this can page Direct Lake columns into memory)."
            )

    dl = (
        model_overview_df["storage_mode"].fillna("").str.contains("Direct Lake", case=False)
        if not model_overview_df.empty
        else pd.Series(dtype=bool)
    )
    if dl.any():
        print(f"Note: {DIRECT_LAKE_NOTE}")

    print("\n--- (a) Model size overview (largest first) ---")
    ranked = model_overview_df.copy()
    if not ranked.empty:
        ranked = ranked.sort_values(
            by=["total_size_bytes", "model_name"],
            ascending=[False, True],
            na_position="last",
        )
        ranked = ranked.assign(
            total_size=ranked["total_size_bytes"].map(format_bytes)
        )
        _show_frame(
            ranked,
            [
                "workspace_name",
                "model_name",
                "storage_mode",
                "total_size",
                "size_source",
                "table_count",
                "column_count",
                "columns_with_hints",
                "note",
                "error_message",
            ],
        )
    else:
        print("(no models)")

    print(f"\n--- (b) Top {top_n} columns by VertiPaq size (with hints) ---")
    if top_columns_df.empty:
        print("(no columns)")
        return
    preview = top_columns_df.copy()
    preview = preview.assign(
        total_size=preview["total_size_bytes"].map(format_bytes),
        dictionary_size=preview["dictionary_size_bytes"].map(format_bytes),
    )
    _show_frame(
        preview,
        [
            "workspace_name",
            "model_name",
            "storage_mode",
            "table_name",
            "column_name",
            "data_type",
            "cardinality",
            "total_size",
            "size_source",
            "dictionary_size",
            "pct_of_model",
            "hint_codes",
            "recommendation",
            "note",
        ],
    )


def write_report(column_df: pd.DataFrame, config: AnalysisConfig) -> None:
    """Optional write of the tidy column DataFrame only; models stay untouched."""
    if not config.save_to_lakehouse:
        return
    if column_df.empty:
        print("Lakehouse write skipped: column DataFrame is empty.")
        return
    mode = (config.output_write_mode or "append").lower()
    print(
        f"Writing {len(column_df)} row(s) to lakehouse table "
        f"'{config.output_table}' (mode={mode})."
    )
    labs.save_as_delta_table(
        dataframe=column_df,
        delta_table_name=config.output_table,
        write_mode=mode,
        merge_schema=True,
        lakehouse=config.output_lakehouse,
        workspace=config.output_workspace,
    )


def run_analysis(
    config: AnalysisConfig | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Run the read-only multi-model VertiPaq analysis.

    Returns ``(column_df, model_overview_df, top_columns_df)``. Never refreshes
    or exports via VertiPaq Analyzer. ``save_to_lakehouse`` is the only write,
    and it targets a monitoring table — not the semantic models under inspection.
    """
    cfg = config or AnalysisConfig()
    if cfg.top_n <= 0:
        raise ValueError("top_n must be greater than 0.")
    if cfg.cardinality_threshold < 0:
        raise ValueError("cardinality_threshold must be greater than or equal to 0.")
    if cfg.min_model_share_pct < 0:
        raise ValueError("min_model_share_pct must be greater than or equal to 0.")

    checked_at = _now_utc()
    print(
        f"Starting VertiPaq multi-model memory analysis at {checked_at.isoformat()}; "
        f"top_n={cfg.top_n}; cardinality_threshold={cfg.cardinality_threshold}; "
        f"min_model_share_pct={cfg.min_model_share_pct}; "
        f"save_to_lakehouse={cfg.save_to_lakehouse}; "
        f"read_stats_from_data={cfg.read_stats_from_data}."
    )

    column_rows: list[dict[str, Any]] = []
    overview_rows: list[dict[str, Any]] = []

    workspaces = resolve_workspace_targets(cfg)
    if not workspaces:
        print("No workspaces could be resolved.")
        column_df = empty_column_report()
        overview_df = empty_model_overview()
        top_df = empty_column_report()
        print_summary(column_df, overview_df, top_df, top_n=cfg.top_n)
        return column_df, overview_df, top_df

    for workspace_name, workspace_id in workspaces:
        print(f"\n=== Workspace: {workspace_name} ===")
        try:
            models = list_workspace_models(workspace_id)
        except Exception as exc:
            message = f"list_datasets failed: {exc}"
            print(f"  {message}")
            overview_rows.append(
                _error_model_row(
                    workspace_name=workspace_name,
                    workspace_id=workspace_id,
                    model_name=None,
                    model_id=None,
                    error_message=message,
                    checked_at=checked_at,
                )
            )
            column_rows.append(
                _error_column_row(
                    workspace_name=workspace_name,
                    workspace_id=workspace_id,
                    model_name=None,
                    model_id=None,
                    error_message=message,
                    checked_at=checked_at,
                )
            )
            if not cfg.continue_on_error:
                raise
            continue

        for model_name, model_id in _iter_model_refs(models):
            if not _is_included(model_name, cfg):
                continue
            if cfg.skip_default_semantic_models:
                try:
                    if labs.is_default_semantic_model(
                        dataset=model_id, workspace=workspace_id
                    ):
                        print(f"  Skipping default semantic model '{model_name}'.")
                        continue
                except Exception as exc:
                    print(f"  is_default_semantic_model failed for '{model_name}': {exc}")

            print(f"  Model: {model_name}")
            try:
                rows, overview = inspect_model(
                    workspace_name=workspace_name,
                    workspace_id=workspace_id,
                    model_name=model_name,
                    model_id=model_id,
                    config=cfg,
                    checked_at=checked_at,
                )
                column_rows.extend(rows)
                overview_rows.append(overview)
            except Exception as exc:
                message = str(exc)
                print(f"  Error analysing '{model_name}': {message}")
                overview_rows.append(
                    _error_model_row(
                        workspace_name=workspace_name,
                        workspace_id=workspace_id,
                        model_name=model_name,
                        model_id=model_id,
                        error_message=message,
                        checked_at=checked_at,
                    )
                )
                column_rows.append(
                    _error_column_row(
                        workspace_name=workspace_name,
                        workspace_id=workspace_id,
                        model_name=model_name,
                        model_id=model_id,
                        error_message=message,
                        checked_at=checked_at,
                    )
                )
                if not cfg.continue_on_error:
                    raise

    column_df = (
        pd.DataFrame(column_rows, columns=COLUMN_RESULT_COLUMNS)
        if column_rows
        else empty_column_report()
    )
    overview_df = (
        pd.DataFrame(overview_rows, columns=MODEL_OVERVIEW_COLUMNS)
        if overview_rows
        else empty_model_overview()
    )
    if not overview_df.empty:
        overview_df = overview_df.sort_values(
            by=["total_size_bytes", "workspace_name", "model_name"],
            ascending=[False, True, True],
            na_position="last",
        ).reset_index(drop=True)

    success_columns = column_df
    if not column_df.empty:
        success_columns = column_df[column_df["error_message"].isna()].copy()
    if success_columns.empty:
        top_df = empty_column_report()
    else:
        top_df = (
            success_columns.sort_values(
                by=["total_size_bytes", "cardinality"],
                ascending=[False, False],
                na_position="last",
            )
            .head(cfg.top_n)
            .reset_index(drop=True)
        )

    print_summary(column_df, overview_df, top_df, top_n=cfg.top_n)
    write_report(column_df, cfg)
    return column_df, overview_df, top_df


# Notebook entry point. Semantic models are never modified.
column_df, model_overview_df, top_columns_df = run_analysis(CONFIG)

"""Direct Lake fallback, guardrail, and framing health check.

Read-only Microsoft Fabric notebook script. Discovers Direct Lake semantic
models in one or more workspaces, then reports per table:

* DirectLakeBehavior and DirectQuery fallback reason
* Guardrail utilisation (rows, Parquet files, row groups, model size)
  versus the workspace capacity SKU (trial SKUs such as FTL64 map to F64)
* Framing freshness (last model/table refresh vs. latest Delta commit)

Models are never refreshed, reframed, or otherwise changed. The only optional
write is appending the result DataFrame to a Lakehouse Delta table.

Stats and framing read the source **Lakehouse** Delta tables in OneLake, not
the SQL analytics endpoint. Warehouse / SQL-endpoint-only sources stay UNKNOWN.

Requires Semantic Link Labs and lxml in a Fabric notebook:

    %pip install semantic-link-labs lxml --q
"""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import sempy.fabric as fabric
import sempy_labs as labs
from sempy_labs.directlake import (
    check_fallback_reason,
    get_directlake_guardrails_for_sku,
    get_sku_size,
)

try:
    from sempy_labs.directlake import get_direct_lake_guardrails
except ImportError:  # older semantic-link-labs
    from sempy_labs.directlake._guardrails import get_direct_lake_guardrails
from sempy_labs.lakehouse import get_lakehouse_tables
from sempy_labs.tom import connect_semantic_model

# FallbackReasonID 1 = "This table is not framed" in check_fallback_reason.
FALLBACK_REASON_NOT_FRAMED = 1
RESULT_COLUMNS = [
    "workspace_name",
    "workspace_id",
    "model_name",
    "model_id",
    "sku",
    "direct_lake_behavior",
    "table_name",
    "partition_mode",
    "source_type",
    "source_workspace",
    "source_item",
    "source_schema",
    "source_table",
    "uses_sql_endpoint",
    "fallback_reason_id",
    "fallback_reason",
    "row_count",
    "parquet_files",
    "row_groups",
    "table_size_bytes",
    "model_size_bytes",
    "parquet_files_limit",
    "row_groups_limit",
    "row_count_limit",
    "model_size_limit_bytes",
    "parquet_files_usage_pct",
    "row_groups_usage_pct",
    "row_count_usage_pct",
    "model_size_usage_pct",
    "guardrail_status",
    "last_reframe_utc",
    "delta_last_commit_utc",
    "framing_status",
    "error_message",
    "note",
    "checked_at_utc",
]

_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
ONELAKE_DFS_HOST = "onelake.dfs.fabric.microsoft.com"

# ---------------------------------------------------------------------------
# Guardrail lookup: trial SKU mapping and Learn fallback table
# ---------------------------------------------------------------------------
# get_sku_size() returns capacity SKUs such as FTL64 (Fabric trial ≈ F64).
# The published Direct Lake table uses F-SKUs and combined cells like
# "F64/FT1/P1", so we map aliases before matching.
SKU_TO_FABRIC_F = {
    "FT1": "F64",
    "TRIAL": "F64",
    "FABRICTRIAL": "F64",
    "TRIALCAPACITY": "F64",
    "P1": "F64",
    "P2": "F128",
    "P3": "F256",
    "P4": "F512",
    "P5": "F1024",
    "A1": "F8",
    "A2": "F16",
    "A3": "F32",
    "A4": "F64",
    "A5": "F128",
    "A6": "F256",
    "A7": "F512",
    "A8": "F1024",
    "EM": "F8",
    "EM1": "F8",
    "EM2": "F16",
    "EM3": "F32",
}

# Last-resort copy of the published Direct Lake capacity guardrails.
# Re-check against GUARDRAIL_DOC_URL if Microsoft updates the table.
# Tuple: parquet files / table, row groups / table, rows / table,
# max model size bytes (None = Unlimited). Used only when live lookup
# (sempy_labs + Learn HTML) returns nothing.
_GB = 1024**3
DIRECT_LAKE_GUARDRAILS_STATIC: dict[str, tuple[int, int, int, int | None]] = {
    "F2": (1_000, 1_000, 300_000_000, 10 * _GB),
    "F4": (1_000, 1_000, 300_000_000, 10 * _GB),
    "F8": (1_000, 1_000, 300_000_000, 10 * _GB),
    "F16": (1_000, 1_000, 300_000_000, 20 * _GB),
    "F32": (1_000, 1_000, 300_000_000, 40 * _GB),
    "F64": (5_000, 5_000, 1_500_000_000, None),
    "FT1": (5_000, 5_000, 1_500_000_000, None),
    "P1": (5_000, 5_000, 1_500_000_000, None),
    "F128": (5_000, 5_000, 3_000_000_000, None),
    "P2": (5_000, 5_000, 3_000_000_000, None),
    "F256": (5_000, 5_000, 6_000_000_000, None),
    "P3": (5_000, 5_000, 6_000_000_000, None),
    "F512": (10_000, 10_000, 12_000_000_000, None),
    "P4": (10_000, 10_000, 12_000_000_000, None),
    "F1024": (10_000, 10_000, 24_000_000_000, None),
    "P5": (10_000, 10_000, 24_000_000_000, None),
    "F2048": (10_000, 10_000, 24_000_000_000, None),
    "F4096": (10_000, 10_000, 24_000_000_000, None),
    "F8192": (10_000, 10_000, 24_000_000_000, None),
}
GUARDRAIL_DOC_URL = (
    "https://learn.microsoft.com/en-us/fabric/fundamentals/"
    "direct-lake-overview#fabric-capacity-requirements"
)
GUARDRAIL_HTML_URLS = (
    "https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview",
    "https://learn.microsoft.com/fabric/fundamentals/direct-lake-overview",
    "https://learn.microsoft.com/power-bi/enterprise/directlake-overview",
)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CheckConfig:
    """Read-only run options. Models are never modified.

    ``write_output=True`` only appends/overwrites the result DataFrame in a
    Lakehouse table. ``count_small_tables`` allows a full ``COUNT(*)`` when
    Delta log ``numRecords`` is missing, but only under ``small_table_max_bytes``.
    """

    # Empty tuple = notebook / attached-lakehouse workspace.
    workspaces: tuple[str, ...] = ()
    include_models: tuple[str, ...] = ()
    exclude_models: tuple[str, ...] = ()
    skip_default_semantic_models: bool = False
    warn_pct: float = 70.0
    critical_pct: float = 90.0
    continue_on_error: bool = True
    write_output: bool = False
    output_workspace: str | None = None
    output_lakehouse: str | None = None
    output_table: str = "direct_lake_health"
    output_write_mode: str = "append"
    # Full COUNT(*) only when Delta log stats are missing and the table is small.
    count_small_tables: bool = True
    small_table_max_bytes: int = 256 * 1024 * 1024
    max_files_for_row_groups: int = 200


# Adjust this config before a scheduled run. Models are never modified.
CONFIG = CheckConfig(
    workspaces=(),  # e.g. ("Sales Analytics", "Finance")
    include_models=(),  # e.g. ("Sales DL",)
    exclude_models=(),  # e.g. ("Sandbox Model",)
    skip_default_semantic_models=False,
    warn_pct=70.0,
    critical_pct=90.0,
    continue_on_error=True,
    write_output=False,  # True writes the result DataFrame only
    output_workspace=None,
    output_lakehouse=None,  # defaults to the lakehouse attached to the notebook
    output_table="direct_lake_health",
    output_write_mode="append",
    count_small_tables=True,
    small_table_max_bytes=256 * 1024 * 1024,
    max_files_for_row_groups=200,
)


# ---------------------------------------------------------------------------
# Dependency check
# ---------------------------------------------------------------------------


def _lxml_available() -> bool:
    """Return True if lxml can be imported (needed by pd.read_html)."""
    try:
        import lxml  # noqa: F401

        return True
    except ImportError:
        return False


def _warn_if_lxml_missing() -> bool:
    """Non-fatal check: SKU guardrails HTML parse needs lxml. Return True if present."""
    if _lxml_available():
        return True
    print(
        "Warning: optional dependency 'lxml' is not installed. "
        "SKU guardrail lookup (pd.read_html) will fail. "
        "Install with: %pip install semantic-link-labs lxml --q"
    )
    return False


def _is_lakehouse_attached() -> bool:
    """Return True if Semantic Link Labs reports a lakehouse on this notebook."""
    try:
        from sempy_labs.lakehouse import lakehouse_attached

        return bool(lakehouse_attached())
    except Exception:
        try:
            from sempy_labs.lakehouse._lakehouse import lakehouse_attached

            return bool(lakehouse_attached())
        except Exception:
            return False


def _default_lakehouse_present() -> bool:
    """True when the notebook has a default lakehouse mount or context id."""
    if os.path.isdir("/lakehouse/default"):
        return True
    try:
        import notebookutils

        ctx = notebookutils.runtime.context
        if isinstance(ctx, dict):
            for key, value in ctx.items():
                if value and "lakehouse" in str(key).lower():
                    return True
    except Exception:
        pass
    return _is_lakehouse_attached()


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


def _is_uuid(value: Any) -> bool:
    """Return True if value looks like a GUID (workspace / lakehouse id)."""
    text = str(value or "").strip()
    return bool(text) and _UUID_RE.match(text) is not None


def _now_utc() -> datetime:
    """Current UTC time truncated to seconds (run timestamp)."""
    return datetime.now(timezone.utc).replace(microsecond=0)


def _normalize_name(value: Any) -> str:
    """Case-fold a name and strip Spark/SQL backticks for comparisons."""
    return str(value or "").strip().strip("`").lower()


def _pick_column(frame: pd.DataFrame, *candidates: str) -> str | None:
    """Find a DataFrame column ignoring spaces and case (sempy column names vary)."""
    if frame is None or frame.empty:
        lowered = {}
    else:
        lowered = {str(col).lower().replace(" ", ""): col for col in frame.columns}
    for candidate in candidates:
        key = candidate.lower().replace(" ", "")
        if key in lowered:
            return lowered[key]
    return None


def _first_present(row: pd.Series, *candidates: str) -> Any:
    """Return the first matching cell on a row, ignoring spaces and case."""
    lowered = {str(col).lower().replace(" ", ""): col for col in row.index}
    for candidate in candidates:
        key = candidate.lower().replace(" ", "")
        if key in lowered:
            return row[lowered[key]]
    return None


def _as_optional_int(value: Any) -> int | None:
    """Coerce Spark/pandas/pyarrow values to int, or None if missing."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "as_py"):
        value = value.as_py()
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _map_sku_to_fabric_f(sku: str | None) -> str | None:
    """Map trial / Power BI SKUs to the Fabric F-SKU used in the guardrail table."""
    if not sku:
        return None
    upper = str(sku).strip().upper().replace(" ", "")
    if not upper:
        return None
    if upper in SKU_TO_FABRIC_F:
        return SKU_TO_FABRIC_F[upper]
    ftl = re.fullmatch(r"FTL(\d+)", upper)
    if ftl:
        return f"F{ftl.group(1)}"
    ft = re.fullmatch(r"FT(\d+)", upper)
    if ft:
        number = int(ft.group(1))
        return "F64" if number == 1 else f"F{number}"
    if upper.startswith("F") and upper[1:].isdigit():
        return f"F{int(upper[1:])}"
    return None


def _sku_guardrail_candidates(sku: str | None) -> list[str]:
    """Original SKU plus mapped F-SKU, in lookup order (e.g. FTL64, F64)."""
    if not sku:
        return []
    text = str(sku).strip()
    upper = text.upper().replace(" ", "")
    mapped = _map_sku_to_fabric_f(text)
    candidates: list[str] = []
    for item in (text, upper, mapped):
        if not item:
            continue
        if item not in candidates and item.upper() not in {c.upper() for c in candidates}:
            candidates.append(item)
    return candidates


def _parse_limit(value: Any) -> int | None:
    """Parse a guardrail cell (e.g. '1,000', 'Unlimited', 300)."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip().replace("^1^", "")
    if not text or text.lower() in {"nan", "none", "unlimited", "-", "n/a"}:
        return None
    text = text.replace(",", "")
    try:
        number = float(text)
    except ValueError:
        return None
    if not math.isfinite(number):
        return None
    return int(number)


def _usage_pct(actual: int | float | None, limit: int | float | None) -> float | None:
    """Percent of a SKU limit used, or None when actual or limit is missing."""
    if actual is None or limit is None or limit <= 0:
        return None
    return round((float(actual) / float(limit)) * 100.0, 2)


def _guardrail_status(
    percentages: list[float | None],
    warn_pct: float,
    critical_pct: float,
) -> str:
    """Worst status among available usage percentages (OK / WARN / CRITICAL / UNKNOWN)."""
    present = [pct for pct in percentages if pct is not None]
    if not present:
        return "UNKNOWN"
    highest = max(present)
    if highest >= critical_pct:
        return "CRITICAL"
    if highest >= warn_pct:
        return "WARN"
    return "OK"


def _to_utc_datetime(value: Any) -> datetime | None:
    """Parse Spark, pandas, .NET, or epoch timestamps to timezone-aware UTC."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(float(value)) or value <= 0:
            return None
        if value > 1e12:
            parsed = pd.to_datetime(value, unit="ms", utc=True, errors="coerce")
        elif value > 1e9:
            parsed = pd.to_datetime(value, unit="s", utc=True, errors="coerce")
        else:
            parsed = pd.to_datetime(value, utc=True, errors="coerce")
        if pd.isna(parsed) or parsed.year <= 1:
            return None
        return parsed.to_pydatetime()

    if hasattr(value, "Year"):
        try:
            if int(value.Year) <= 1:
                return None
        except (TypeError, ValueError):
            return None
        try:
            iso = value.ToString("o")
            parsed = pd.to_datetime(iso, utc=True, errors="coerce")
        except Exception:
            try:
                parsed = pd.Timestamp(
                    year=int(value.Year),
                    month=int(value.Month),
                    day=int(value.Day),
                    hour=int(value.Hour),
                    minute=int(value.Minute),
                    second=int(value.Second),
                    tz="UTC",
                )
            except Exception:
                return None
        if pd.isna(parsed) or parsed.year <= 1:
            return None
        return parsed.to_pydatetime()

    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(parsed) or parsed.year <= 1:
        return None
    return parsed.to_pydatetime()


def _enum_name(value: Any) -> str | None:
    """TOM enum to short name (e.g. DirectLakeMode.DirectLake -> DirectLake)."""
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "nan"}:
        return None
    return text.split(".")[-1]


def empty_report() -> pd.DataFrame:
    """Empty result with the stable output schema (no rows, not a health signal)."""
    return pd.DataFrame(columns=RESULT_COLUMNS)


def resolve_workspace_targets(config: CheckConfig) -> list[tuple[str, str]]:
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
    """List semantic models via REST so the check stays read-only.

    ``fabric.list_datasets(mode='xmla')`` requires ReadWrite on each model.
    REST listing is sufficient for discovery.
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


def _is_included(model_name: str, config: CheckConfig) -> bool:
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


def _flatten_column_name(col: Any) -> str:
    """Flatten a MultiIndex HTML column and strip Learn footnotes such as ^1^."""
    if isinstance(col, tuple):
        col = " ".join(str(part) for part in col if part and str(part) != "nan")
    return str(col).replace("^1^", "").strip().lower()


def _guardrail_cell(frame: pd.DataFrame, *needles: str) -> Any:
    """Read the first row's cell whose column name contains all needle tokens."""
    if frame is None or frame.empty:
        return None
    columns = {_flatten_column_name(col): col for col in frame.columns}
    for needle in needles:
        tokens = [token for token in _flatten_column_name(needle).split() if token]
        for name, original in columns.items():
            if all(token in name for token in tokens):
                series = frame[original]
                if series is None or len(series) == 0:
                    continue
                try:
                    return series.iloc[0]
                except Exception:
                    continue
    return None


def _rows_limit_from_cell(value: Any, column_hint: str | None) -> int | None:
    """Convert 'rows per table (millions)' cells to an absolute row limit."""
    parsed = _parse_limit(value)
    if parsed is None:
        return None
    hint = (column_hint or "").lower()
    if "million" in hint or parsed < 100_000:
        return parsed * 1_000_000
    return parsed


def _sku_tokens_from_cell(value: Any) -> set[str]:
    """Split combined Learn cells such as 'F64/FT1/P1' or 'F64, P1'."""
    text = str(value or "").replace("^1^", " ")
    parts = re.split(r"[/,;\|]+|\s+", text.upper())
    return {part.strip() for part in parts if part.strip() and part.strip() != "NAN"}


def _sku_column(frame: pd.DataFrame) -> Any:
    """Prefer a column named like Fabric SKU; otherwise use the first column."""
    for col in frame.columns:
        flat = _flatten_column_name(col)
        if "sku" in flat or flat.startswith("fabric"):
            return col
    return frame.columns[0]


def _match_guardrail_rows(frame: pd.DataFrame, sku: str) -> pd.DataFrame:
    """Match SKU rows after splitting combined cells such as F64/FT1/P1."""
    if frame is None or frame.empty or not sku:
        return frame.iloc[0:0] if frame is not None else pd.DataFrame()
    wanted = {sku.strip().upper()}
    mapped = _map_sku_to_fabric_f(sku)
    if mapped:
        wanted.add(mapped.upper())
    col = _sku_column(frame)
    mask = frame[col].map(lambda cell: bool(wanted & _sku_tokens_from_cell(cell)))
    return frame[mask]


def _limits_dict_from_row(
    frame: pd.DataFrame, lookup_sku: str, original_sku: str, source: str
) -> dict[str, Any]:
    """Parse one matched guardrail row into the limits dict used by the report."""
    parquet_limit = _parse_limit(
        _guardrail_cell(frame, "parquet files per table", "parquet files")
    )
    row_group_limit = _parse_limit(
        _guardrail_cell(frame, "row groups per table", "row groups")
    )
    rows_col = None
    for col in frame.columns:
        flat = _flatten_column_name(col)
        if "rows per table" in flat or (flat.endswith("rows") and "table" in flat):
            rows_col = flat
            break
    row_count_limit = _rows_limit_from_cell(
        _guardrail_cell(frame, "rows per table", "rows per table (millions)"),
        rows_col,
    )
    model_size_gb = _parse_limit(
        _guardrail_cell(frame, "max model size", "max model size on disk")
    )
    return {
        "parquet_files_limit": parquet_limit,
        "row_groups_limit": row_group_limit,
        "row_count_limit": row_count_limit,
        "model_size_limit_bytes": None if model_size_gb is None else model_size_gb * 1024**3,
        "lookup_sku": lookup_sku,
        "source": source,
        "note": None,
    }


def _limits_from_static(sku: str | None) -> dict[str, Any] | None:
    """Look up DIRECT_LAKE_GUARDRAILS_STATIC after mapping trial/P/A/EM aliases."""
    for candidate in _sku_guardrail_candidates(sku):
        key = candidate.upper().replace(" ", "")
        row = DIRECT_LAKE_GUARDRAILS_STATIC.get(key)
        if row is None:
            mapped = _map_sku_to_fabric_f(key)
            row = DIRECT_LAKE_GUARDRAILS_STATIC.get(mapped or "")
            key = mapped or key
        if row is None:
            continue
        files, groups, rows, model_bytes = row
        return {
            "parquet_files_limit": files,
            "row_groups_limit": groups,
            "row_count_limit": rows,
            "model_size_limit_bytes": model_bytes,
            "lookup_sku": key,
            "source": f"static fallback (re-check {GUARDRAIL_DOC_URL})",
            "note": None,
        }
    return None


def _read_guardrail_html() -> pd.DataFrame | None:
    """Fetch the published Direct Lake SKU table from Microsoft Learn (needs lxml)."""
    for url in GUARDRAIL_HTML_URLS:
        try:
            tables = pd.read_html(url)
        except Exception:
            continue
        for table in tables:
            if table is None or table.empty:
                continue
            col0 = _flatten_column_name(table.columns[0])
            sample = str(table.iloc[0, 0])
            looks_like_sku = bool(re.search(r"\bF\d+", sample, re.I))
            if looks_like_sku or ("fabric" in col0 and "sku" in col0):
                return table
    return None


def _guardrail_limits_from_sku(sku: str | None) -> dict[str, Any]:
    """Resolve SKU limits: sempy_labs, then Learn HTML, then the static table.

    ``get_directlake_guardrails_for_sku`` does exact equality on the first
    column, so FTL64 and combined cells like F64/FT1/P1 miss. We therefore
    split cells ourselves and keep a documented static fallback.
    """
    empty: dict[str, Any] = {
        "parquet_files_limit": None,
        "row_groups_limit": None,
        "row_count_limit": None,
        "model_size_limit_bytes": None,
        "lookup_sku": None,
        "source": None,
        "note": None,
    }
    if not sku:
        empty["note"] = "capacity SKU is unknown"
        return empty

    candidates = _sku_guardrail_candidates(sku)
    last_error = None

    # Order: SKU helper (may miss combined cells), full Learn table with
    # split-match, live HTML scrape, then the static copy as last resort.
    for candidate in candidates:
        try:
            frame = get_directlake_guardrails_for_sku(candidate)
        except Exception as exc:
            last_error = str(exc)
            continue
        if frame is not None and not frame.empty:
            matched = _match_guardrail_rows(frame, candidate)
            use = matched if matched is not None and not matched.empty else frame
            if use is not None and not use.empty:
                print(f"  Guardrail source: sempy_labs.get_directlake_guardrails_for_sku({candidate})")
                return _limits_dict_from_row(use, candidate, sku, "sempy_labs")

    full = None
    try:
        full = get_direct_lake_guardrails()
    except Exception as exc:
        last_error = str(exc)
        print(f"Could not load Direct Lake guardrail table from sempy_labs: {exc}")

    if full is not None and not full.empty:
        for candidate in candidates:
            matched = _match_guardrail_rows(full, candidate)
            if matched is not None and not matched.empty:
                print(
                    f"  Guardrail source: sempy_labs.get_direct_lake_guardrails "
                    f"(matched {candidate} by splitting SKU cells)"
                )
                return _limits_dict_from_row(matched, candidate, sku, "sempy_labs")

    html = _read_guardrail_html()
    if html is not None and not html.empty:
        for candidate in candidates:
            matched = _match_guardrail_rows(html, candidate)
            if matched is not None and not matched.empty:
                print(
                    f"  Guardrail source: {GUARDRAIL_DOC_URL} "
                    f"(matched {candidate} by splitting SKU cells)"
                )
                return _limits_dict_from_row(
                    matched, candidate, sku, "learn.microsoft.com"
                )

    static = _limits_from_static(sku)
    if static is not None:
        print(
            f"  Guardrail source: static fallback for {static['lookup_sku']} "
            f"(live lookup returned nothing; re-check {GUARDRAIL_DOC_URL})"
        )
        return static

    tried = ", ".join(candidates)
    empty["note"] = f"no guardrail row for SKU {sku} (tried {tried})"
    if last_error:
        empty["note"] = _join_notes(empty["note"], last_error)
    print(f"No Direct Lake guardrail row found for SKU {sku} (tried {tried}).")
    return empty


# ---------------------------------------------------------------------------
# Delta log stats (files, rows, row groups) and framing via Delta history
# ---------------------------------------------------------------------------


def _try_spark() -> Any:
    """Active Spark session, or None in a pure Python notebook without Spark."""
    try:
        from pyspark.sql import SparkSession

        return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    except Exception:
        return None


def _resolve_workspace_lakehouse_ids(
    lakehouse: str | None, workspace: str | None
) -> tuple[str | None, str | None]:
    """Resolve names or GUIDs to (workspace_id, lakehouse_id) for OneLake paths."""
    workspace_id = str(workspace).strip() if workspace and _is_uuid(workspace) else None
    lakehouse_id = str(lakehouse).strip() if lakehouse and _is_uuid(lakehouse) else None
    if workspace_id and lakehouse_id:
        return workspace_id, lakehouse_id
    try:
        from sempy_labs._helper_functions import (
            resolve_lakehouse_name_and_id,
            resolve_workspace_name_and_id,
        )

        _ws_name, ws_id = resolve_workspace_name_and_id(workspace)
        _lh_name, lh_id = resolve_lakehouse_name_and_id(lakehouse, ws_id)
        return str(ws_id), str(lh_id)
    except Exception:
        pass
    if workspace_id and lakehouse:
        try:
            items = fabric.list_items(type="Lakehouse", workspace=workspace_id)
            name_col = _pick_column(items, "Display Name", "Name")
            id_col = _pick_column(items, "Id", "Item Id")
            if name_col and id_col:
                wanted = _normalize_name(lakehouse)
                for _, row in items.iterrows():
                    if _normalize_name(row[name_col]) == wanted:
                        return workspace_id, str(row[id_col])
        except Exception:
            pass
    return workspace_id, lakehouse_id


def _onelake_table_paths(
    workspace_id: str | None,
    lakehouse_id: str | None,
    schema_name: str | None,
    table_name: str,
) -> list[str]:
    """Candidate abfss paths for a Lakehouse Delta table (schema and dbo variants).

    Paths always target the Lakehouse item in OneLake, never the SQL analytics
    endpoint. Schema-enabled lakehouses use Tables/<schema>/<table>; others use
    Tables/<table>. Both are tried when the schema is dbo/empty.
    """
    if not workspace_id or not lakehouse_id or not table_name:
        return []
    schema = (schema_name or "").strip() or None
    paths: list[str] = []
    try:
        from sempy_labs._helper_functions import create_abfss_path

        # dbo may live at Tables/<table> (no schema folder) or Tables/dbo/<table>.
        if schema and schema.lower() not in {"dbo"}:
            paths.append(
                create_abfss_path(lakehouse_id, workspace_id, table_name, schema)
            )
        else:
            paths.append(create_abfss_path(lakehouse_id, workspace_id, table_name, None))
            if schema and schema.lower() == "dbo":
                paths.append(
                    create_abfss_path(lakehouse_id, workspace_id, table_name, "dbo")
                )
    except Exception:
        base = f"abfss://{workspace_id}@{ONELAKE_DFS_HOST}/{lakehouse_id}/Tables"
        if schema and schema.lower() not in {"dbo"}:
            paths.append(f"{base}/{schema}/{table_name}")
        else:
            paths.append(f"{base}/{table_name}")
            if schema and schema.lower() == "dbo":
                paths.append(f"{base}/dbo/{table_name}")
    # Preserve order, drop duplicates.
    unique: list[str] = []
    for path in paths:
        if path and path not in unique:
            unique.append(path)
    return unique


def _delta_ident(path: str) -> str:
    """Quote an abfss path for Spark SQL: delta.`abfss://...`."""
    escaped = path.replace("`", "``")
    return f"delta.`{escaped}`"


def _spark_delta_table(spark: Any, path: str) -> Any:
    """DeltaTable.forPath from delta-spark (read-only metadata / history)."""
    try:
        from delta.tables import DeltaTable

        return DeltaTable.forPath(spark, path)
    except Exception:
        try:
            from pyspark.sql.delta.tables import DeltaTable

            return DeltaTable.forPath(spark, path)
        except Exception:
            return None


def _dict_get_ci(payload: dict[str, Any], *names: str) -> Any:
    """Case-insensitive dict get (Spark detail() keys vary by runtime)."""
    lowered = {str(key).lower().replace("_", ""): value for key, value in payload.items()}
    for name in names:
        key = name.lower().replace("_", "")
        if key in lowered:
            return lowered[key]
    return None


def _parse_stats_num_records(stats: Any) -> int | None:
    """Read numRecords from a Delta add.stats dict or JSON string (no table scan)."""
    if stats is None:
        return None
    if isinstance(stats, dict):
        return _as_optional_int(
            stats.get("numRecords") or stats.get("num_records") or stats.get("numRows")
        )
    text = str(stats).strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return _as_optional_int(
                parsed.get("numRecords") or parsed.get("num_records") or parsed.get("numRows")
            )
    except Exception:
        pass
    match = re.search(r'"numRecords"\s*:\s*(\d+)', text)
    return int(match.group(1)) if match else None


def _add_action_fields(add_obj: Any) -> tuple[str | None, int | None, int | None]:
    """Extract (path, num_records, size) from a Delta log add action."""
    if add_obj is None:
        return None, None, None
    if hasattr(add_obj, "asDict"):
        add_obj = add_obj.asDict(recursive=True)
    if not isinstance(add_obj, dict):
        return None, None, None
    path = add_obj.get("path")
    size = _as_optional_int(add_obj.get("size") or add_obj.get("sizeInBytes"))
    records = _parse_stats_num_records(add_obj.get("stats") or add_obj.get("statistics"))
    return None if path is None else str(path), records, size


def _fs_ls(path: str) -> list[str]:
    """Read-only directory listing (notebookutils, then Spark binaryFile)."""
    names: list[str] = []
    try:
        import notebookutils

        for item in notebookutils.fs.ls(path):
            entry = getattr(item, "path", None) or getattr(item, "name", None)
            if entry:
                names.append(str(entry))
    except Exception:
        pass
    if names:
        return names
    spark = _try_spark()
    if spark is None:
        return names
    try:
        rows = spark.read.format("binaryFile").option("recursiveFileLookup", "false").load(path)
        names = [str(row["path"]) for row in rows.select("path").collect()]
    except Exception:
        pass
    return names


def _apply_add_remove(adds: dict[str, dict[str, Any]], obj: Any, kind: str) -> None:
    """Apply one add or remove action while reconstructing the current snapshot."""
    if kind == "add":
        file_path, records, size = _add_action_fields(obj)
        if file_path:
            adds[file_path] = {"num_records": records, "size": size}
        return
    if obj is None:
        return
    if hasattr(obj, "asDict"):
        obj = obj.asDict(recursive=True)
    if isinstance(obj, dict) and obj.get("path"):
        adds.pop(str(obj["path"]), None)


def _delta_active_adds(spark: Any, table_path: str) -> dict[str, dict[str, Any]]:
    """Current snapshot add files from the latest checkpoint plus later JSON commits."""
    log_path = table_path.rstrip("/") + "/_delta_log"
    entries = _fs_ls(log_path)
    json_files: list[tuple[int, str]] = []
    ckpt_files: list[tuple[int, str]] = []
    for entry in entries:
        name = entry.rstrip("/").split("/")[-1]
        full = entry if "://" in entry or entry.startswith("/") else f"{log_path}/{name}"
        match = re.match(r"^(\d+)\.json$", name)
        if match:
            json_files.append((int(match.group(1)), full))
            continue
        match = re.match(r"^(\d+)\.checkpoint\.parquet$", name)
        if match:
            ckpt_files.append((int(match.group(1)), full))

    adds: dict[str, dict[str, Any]] = {}
    latest_ckpt = max(ckpt_files, key=lambda item: item[0]) if ckpt_files else None
    if latest_ckpt is not None and spark is not None:
        try:
            ckpt = spark.read.parquet(latest_ckpt[1])
            if "add" in ckpt.columns:
                for row in ckpt.select("add").where("add IS NOT NULL").collect():
                    _apply_add_remove(adds, row["add"], "add")
            if "remove" in ckpt.columns:
                for row in ckpt.select("remove").where("remove IS NOT NULL").collect():
                    _apply_add_remove(adds, row["remove"], "remove")
        except Exception:
            adds = {}
            latest_ckpt = None

    start_version = latest_ckpt[0] if latest_ckpt is not None else -1
    for version, json_path in sorted(json_files):
        if version <= start_version:
            continue
        parsed_lines = False
        if spark is not None:
            try:
                commit = spark.read.json(json_path)
                if "add" in commit.columns:
                    for row in commit.select("add").where("add IS NOT NULL").collect():
                        _apply_add_remove(adds, row["add"], "add")
                if "remove" in commit.columns:
                    for row in commit.select("remove").where("remove IS NOT NULL").collect():
                        _apply_add_remove(adds, row["remove"], "remove")
                parsed_lines = True
            except Exception:
                parsed_lines = False
        if parsed_lines:
            continue
        try:
            import notebookutils

            text = notebookutils.fs.head(json_path, 8 * 1024 * 1024)
            for line in str(text).splitlines():
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if "add" in obj:
                    _apply_add_remove(adds, obj["add"], "add")
                if "remove" in obj:
                    _apply_add_remove(adds, obj["remove"], "remove")
        except Exception:
            continue
    return adds


def _local_table_dir(schema_name: str | None, table_name: str) -> str | None:
    """Local path under /lakehouse/default when that mount is the source table."""
    schema = (schema_name or "").strip()
    candidates: list[str] = []
    if schema and schema.lower() not in {"dbo"}:
        candidates.append(f"/lakehouse/default/Tables/{schema}/{table_name}")
    candidates.append(f"/lakehouse/default/Tables/{table_name}")
    if schema.lower() == "dbo":
        candidates.append(f"/lakehouse/default/Tables/dbo/{table_name}")
    for candidate in candidates:
        if os.path.isdir(candidate):
            return candidate
    return None


def _open_parquet_source(uri: str) -> Any:
    """Open a parquet file on abfss for footer reads (pyarrow.fs, then fsspec)."""
    try:
        import pyarrow.fs as pafs

        filesystem, path = pafs.FileSystem.from_uri(uri)
        return filesystem.open_input_file(path)
    except Exception:
        pass
    try:
        import fsspec

        fs, path = fsspec.core.url_to_fs(uri)
        return fs.open(path, "rb")
    except Exception:
        return None


def _row_groups_from_footers(
    table_path: str,
    relative_files: list[str],
    *,
    schema_name: str | None,
    table_name: str,
    max_files: int,
) -> tuple[int | None, str | None]:
    """Sum parquet footer num_row_groups for active files (metadata only, capped)."""
    files = [name.lstrip("/") for name in relative_files if name][: max(0, max_files)]
    if not files:
        return None, "no active parquet files for row groups"
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return None, "pyarrow is not installed"

    local_dir = _local_table_dir(schema_name, table_name)
    total = 0
    read = 0
    for rel in files:
        handle = None
        opened: Any = None
        try:
            if local_dir:
                candidate = os.path.join(local_dir, rel)
                if os.path.exists(candidate):
                    opened = candidate
            if opened is None:
                handle = _open_parquet_source(f"{table_path.rstrip('/')}/{rel}")
                opened = handle
            if opened is None:
                continue
            parquet_file = pq.ParquetFile(opened)
            total += int(parquet_file.metadata.num_row_groups)
            read += 1
        except Exception:
            continue
        finally:
            if handle is not None:
                try:
                    handle.close()
                except Exception:
                    pass
    if read == 0:
        return None, "could not read parquet footers"
    return total, None


def _num_records_from_deltalake(path: str) -> tuple[int | None, list[str]]:
    """Row count and file list via the deltalake package (add actions, not a scan)."""
    try:
        from deltalake import DeltaTable

        table = DeltaTable(path)
        actions = table.get_add_actions(flatten=True)
        files: list[str] = []
        try:
            files = [str(name) for name in table.files()]
        except Exception:
            files = []
        if actions is None:
            return None, files
        if hasattr(actions, "column_names") and "num_records" in list(actions.column_names):
            total = actions["num_records"].sum()
            if hasattr(total, "as_py"):
                total = total.as_py()
            return _as_optional_int(total), files
        if hasattr(actions, "to_pandas"):
            frame = actions.to_pandas()
            if "num_records" in frame.columns:
                return _as_optional_int(frame["num_records"].sum()), files
    except Exception:
        return None, []
    return None, []


def _delta_stats_from_path(
    path: str,
    *,
    config: CheckConfig,
    schema_name: str | None,
    table_name: str,
) -> dict[str, Any]:
    """Read-only Delta metadata for one OneLake table path.

    Framing uses DESCRIBE HISTORY / DeltaTable.history(1). File count comes
    from detail().numFiles or active add actions. Row count prefers add.stats
    numRecords; COUNT(*) is used only for small tables. Row groups require
    parquet footers (they are not stored in the Delta log).
    """
    result: dict[str, Any] = {
        "parquet_files": None,
        "row_groups": None,
        "row_count": None,
        "table_size_bytes": None,
        "last_commit": None,
        "path": path,
        "error": None,
        "notes": [],
        "active_files": [],
    }
    spark = _try_spark()
    history_errors: list[str] = []
    ident = _delta_ident(path)
    dt = _spark_delta_table(spark, path) if spark is not None else None

    # Framing: latest commit only (history(1)), never a table scan or OPTIMIZE.
    if spark is not None:
        try:
            if dt is not None:
                hist = dt.history(1).collect()
                if hist:
                    payload = hist[0].asDict() if hasattr(hist[0], "asDict") else dict(hist[0])
                    result["last_commit"] = _to_utc_datetime(payload.get("timestamp"))
        except Exception as exc:
            history_errors.append(f"DeltaTable.history failed: {exc}")
        if result["last_commit"] is None:
            try:
                history = spark.sql(f"DESCRIBE HISTORY {ident}")
                if "timestamp" in history.columns and history.take(1):
                    ts = history.orderBy(history["timestamp"].desc()).first()["timestamp"]
                    result["last_commit"] = _to_utc_datetime(ts)
            except Exception as exc:
                history_errors.append(f"DESCRIBE HISTORY failed: {exc}")
        detail_payload: dict[str, Any] = {}
        try:
            if dt is not None:
                detail_row = dt.detail().collect()[0]
                detail_payload = (
                    detail_row.asDict() if hasattr(detail_row, "asDict") else dict(detail_row)
                )
            else:
                detail_row = spark.sql(f"DESCRIBE DETAIL {ident}").first()
                if detail_row is not None:
                    detail_payload = (
                        detail_row.asDict() if hasattr(detail_row, "asDict") else dict(detail_row)
                    )
        except Exception as exc:
            history_errors.append(f"Delta detail failed: {exc}")
        if detail_payload:
            result["parquet_files"] = _as_optional_int(
                _dict_get_ci(detail_payload, "numFiles", "num_files")
            )
            result["table_size_bytes"] = _as_optional_int(
                _dict_get_ci(detail_payload, "sizeInBytes", "size_in_bytes")
            )
            if result["last_commit"] is None:
                result["last_commit"] = _to_utc_datetime(
                    _dict_get_ci(detail_payload, "lastModified", "createdAt")
                )

    adds = _delta_active_adds(spark, path) if spark is not None else {}
    if adds:
        result["active_files"] = list(adds.keys())
        if result["parquet_files"] is None:
            result["parquet_files"] = len(adds)
        records = [item["num_records"] for item in adds.values() if item.get("num_records") is not None]
        if records:
            result["row_count"] = int(sum(records))
        sizes = [item["size"] for item in adds.values() if item.get("size") is not None]
        if result["table_size_bytes"] is None and sizes:
            result["table_size_bytes"] = int(sum(sizes))

    if result["row_count"] is None or not result["active_files"]:
        rust_count, rust_files = _num_records_from_deltalake(path)
        if result["row_count"] is None:
            result["row_count"] = rust_count
        if rust_files and not result["active_files"]:
            result["active_files"] = rust_files
        if result["parquet_files"] is None and rust_files:
            result["parquet_files"] = len(rust_files)

    # COUNT(*) is a full scan; only for small tables when add.stats is missing.
    if (
        result["row_count"] is None
        and config.count_small_tables
        and spark is not None
        and result["table_size_bytes"] is not None
        and result["table_size_bytes"] <= config.small_table_max_bytes
    ):
        try:
            result["row_count"] = spark.read.format("delta").load(path).count()
        except Exception as exc:
            history_errors.append(f"small-table count failed: {exc}")

    row_groups, rg_note = _row_groups_from_footers(
        path,
        result["active_files"],
        schema_name=schema_name,
        table_name=table_name,
        max_files=config.max_files_for_row_groups,
    )
    result["row_groups"] = row_groups

    notes: list[str] = []
    if result["row_groups"] is None:
        notes.append(rg_note or "row groups not in Delta log metadata")
    if result["row_count"] is None:
        notes.append("row count not in Delta log add.stats")
    if result["last_commit"] is None and spark is None:
        result["error"] = "Spark unavailable and Delta history could not be read"
        notes.append(result["error"])
    elif result["last_commit"] is None:
        result["error"] = history_errors[-1] if history_errors else "latest Delta commit could not be read"
        notes.append(result["error"])
    result["notes"] = notes
    return result


class SourceStatsCache:
    """Cache lakehouse listings and per-table Delta metadata."""

    def __init__(self, config: CheckConfig) -> None:
        """Store config and empty caches (one listing / Delta path per run)."""
        self._config = config
        self._tables: dict[tuple[str, str], pd.DataFrame | None] = {}
        self._table_errors: dict[tuple[str, str], str] = {}
        self._delta: dict[str, dict[str, Any]] = {}
        self.details: list[str] = []

    def add_detail(self, message: str) -> None:
        """Record a unique diagnostic for the summary Details line (once per run)."""
        text = str(message).strip()
        if text and text not in self.details:
            self.details.append(text)

    def lakehouse_tables(self, lakehouse: str, workspace: str) -> pd.DataFrame | None:
        """List Lakehouse tables; fall back when extended stats crash on trial SKUs.

        ``extended=True`` asks Semantic Link Labs for file/row/row-group stats. That
        path looks up the raw capacity SKU and then does ``.iloc[0]`` on the
        guardrail frame. Trial SKUs such as FTL64 yield an empty frame, so the
        call raises ``single positional indexer is out-of-bounds``. Retrying
        with ``extended=False`` still returns the table list (including Location);
        file/row/row-group numbers then come from the Delta log instead.
        """
        key = (_normalize_name(workspace), _normalize_name(lakehouse))
        if key in self._tables:
            return self._tables[key]
        try:
            self._tables[key] = get_lakehouse_tables(
                lakehouse=lakehouse,
                workspace=workspace,
                extended=True,
                count_rows=True,
            )
            return self._tables[key]
        except Exception as exc:
            message = str(exc)
            print(
                f"  get_lakehouse_tables(extended=True) failed for '{lakehouse}' "
                f"in '{workspace}': {message}"
            )
            print("  Retrying get_lakehouse_tables(extended=False) for table list only.")
            try:
                self._tables[key] = get_lakehouse_tables(
                    lakehouse=lakehouse,
                    workspace=workspace,
                    extended=False,
                    count_rows=False,
                )
                self._table_errors[key] = (
                    f"lakehouse stats lookup failed: {message}; retried without extended stats"
                )
                self.add_detail(self._table_errors[key])
            except Exception as exc2:
                print(
                    f"  get_lakehouse_tables(extended=False) failed for '{lakehouse}' "
                    f"in '{workspace}': {exc2}"
                )
                self._tables[key] = None
                self._table_errors[key] = (
                    f"lakehouse stats lookup failed: {message}; list retry: {exc2}"
                )
                self.add_detail(self._table_errors[key])
        return self._tables[key]

    def listing_note(self, lakehouse: str, workspace: str) -> str | None:
        """Short error from a failed get_lakehouse_tables call, if any."""
        key = (_normalize_name(workspace), _normalize_name(lakehouse))
        return self._table_errors.get(key)

    def delta_stats(
        self,
        *,
        workspace_id: str | None,
        lakehouse_id: str | None,
        schema_name: str | None,
        table_name: str,
        location: str | None,
    ) -> dict[str, Any]:
        """Delta history and stats for one table; independent of get_lakehouse_tables.

        Reads the Lakehouse OneLake path (abfss), not the SQL analytics endpoint.
        """
        paths: list[str] = []
        if location and not (isinstance(location, float) and pd.isna(location)):
            paths.append(str(location))
        paths.extend(
            _onelake_table_paths(workspace_id, lakehouse_id, schema_name, table_name)
        )
        unique_paths: list[str] = []
        for path in paths:
            if path and path not in unique_paths:
                unique_paths.append(path)
        if not unique_paths:
            return {
                "parquet_files": None,
                "row_groups": None,
                "row_count": None,
                "table_size_bytes": None,
                "last_commit": None,
                "path": None,
                "error": "no OneLake abfss path for Delta history",
                "notes": ["could not construct OneLake table path"],
            }

        last: dict[str, Any] | None = None
        for path in unique_paths:
            if path not in self._delta:
                self._delta[path] = _delta_stats_from_path(
                    path,
                    config=self._config,
                    schema_name=schema_name,
                    table_name=table_name,
                )
            stats = self._delta[path]
            last = stats
            if stats.get("last_commit") is not None or stats.get("parquet_files") is not None:
                return stats
        return last or {
            "parquet_files": None,
            "row_groups": None,
            "row_count": None,
            "table_size_bytes": None,
            "last_commit": None,
            "path": unique_paths[0],
            "error": "latest Delta commit could not be read",
            "notes": [],
        }


def _match_lakehouse_row(
    tables: pd.DataFrame | None,
    schema_name: str | None,
    table_name: str,
) -> pd.Series | None:
    """Pick the get_lakehouse_tables row for a model table (schema-aware)."""
    if tables is None or tables.empty or not table_name:
        return None
    name_col = _pick_column(tables, "Table Name", "Name")
    if name_col is None:
        return None
    matches = tables[tables[name_col].fillna("").map(_normalize_name) == _normalize_name(table_name)]
    schema_col = _pick_column(tables, "Schema Name")
    if schema_col is not None and not matches.empty:
        schemas = matches[schema_col].fillna("dbo").map(_normalize_name)
        if schema_name:
            wanted = _normalize_name(schema_name)
            exact = matches[schemas == wanted]
            if not exact.empty:
                matches = exact
            elif wanted in {"dbo", ""}:
                matches = matches[schemas.isin({"dbo", ""})]
        elif len(matches) > 1:
            dbo_matches = matches[schemas.isin({"dbo", ""})]
            if len(dbo_matches) == 1:
                matches = dbo_matches
    if matches.empty:
        return None
    return matches.iloc[0]


def _table_source_from_tom(table: Any) -> dict[str, Any]:
    """Read Direct Lake partition source and last refresh from TOM (no writes)."""
    info: dict[str, Any] = {
        "partition_mode": None,
        "source_schema": None,
        "source_table": None,
        "expression_name": None,
        "last_reframe": None,
        "is_direct_lake": False,
    }
    try:
        partitions = list(table.Partitions)
    except Exception:
        return info
    if not partitions:
        return info

    chosen = None
    for partition in partitions:
        mode_name = _enum_name(getattr(partition, "Mode", None))
        if mode_name == "DirectLake":
            chosen = partition
            break
    if chosen is None:
        chosen = partitions[0]

    info["partition_mode"] = _enum_name(getattr(chosen, "Mode", None))
    info["is_direct_lake"] = info["partition_mode"] == "DirectLake"
    refresh_times = [_to_utc_datetime(getattr(p, "RefreshedTime", None)) for p in partitions]
    refresh_times = [ts for ts in refresh_times if ts is not None]
    info["last_reframe"] = max(refresh_times) if refresh_times else None

    source = getattr(chosen, "Source", None)
    if source is None:
        return info
    try:
        schema = getattr(source, "SchemaName", None)
        info["source_schema"] = str(schema) if schema else None
    except Exception:
        pass
    try:
        entity = getattr(source, "EntityName", None)
        info["source_table"] = str(entity) if entity else None
    except Exception:
        pass
    try:
        expression = getattr(source, "ExpressionSource", None)
        name = getattr(expression, "Name", None) if expression is not None else None
        info["expression_name"] = str(name) if name else None
    except Exception:
        pass
    return info


def _fallback_lookup(fallback_df: pd.DataFrame) -> dict[str, tuple[int | None, str | None]]:
    """Map table name -> (FallbackReasonID, detail) from check_fallback_reason."""
    lookup: dict[str, tuple[int | None, str | None]] = {}
    if fallback_df is None or fallback_df.empty:
        return lookup
    name_col = _pick_column(fallback_df, "Table Name", "TableName")
    id_col = _pick_column(
        fallback_df, "FallbackReasonID", "Fallback Reason ID", "FallbackReason"
    )
    detail_col = _pick_column(
        fallback_df, "Fallback Reason Detail", "FallbackReasonDetail"
    )
    if name_col is None:
        return lookup
    for _, row in fallback_df.iterrows():
        name = _normalize_name(row[name_col])
        reason_id = _as_optional_int(row[id_col]) if id_col else None
        detail = None if detail_col is None else row[detail_col]
        lookup[name] = (reason_id, None if pd.isna(detail) else str(detail))
    return lookup


def _resolve_source(
    expression_name: str | None,
    sources: list[dict[str, Any]],
) -> dict[str, Any]:
    """Match a table's M expression to get_direct_lake_sources (Lakehouse vs SQL)."""
    if not sources:
        return {}
    if expression_name:
        for source in sources:
            if str(source.get("expressionName") or "") == expression_name:
                return source
    if len(sources) == 1:
        return sources[0]
    return {}


def _primary_note(
    *,
    is_direct_lake: bool,
    guardrail_status: str,
    framing_status: str,
    limits_ok: bool,
    parquet_files: int | None,
    row_count: int | None,
    row_groups: int | None,
    last_reframe: datetime | None,
    delta_commit: datetime | None,
    listing_failed: bool,
) -> str | None:
    """Single short reason for NULL/UNKNOWN on this row."""
    if not is_direct_lake:
        return None
    if guardrail_status == "UNKNOWN":
        if not limits_ok:
            return "no Direct Lake guardrail limits for this SKU"
        if parquet_files is None and row_count is None:
            if listing_failed:
                return "lakehouse table stats could not be read"
            return "Delta log stats could not be read"
        if row_groups is None:
            return "row groups could not be read from parquet footers"
    if framing_status == "UNKNOWN":
        if last_reframe is None:
            return "last reframe time is missing"
        if delta_commit is None:
            return "latest Delta commit could not be read"
    if row_groups is None and (parquet_files is not None or row_count is not None):
        return "row groups could not be read from parquet footers"
    return None


def _framing_status(
    fallback_reason_id: int | None,
    last_reframe: datetime | None,
    delta_commit: datetime | None,
    is_direct_lake: bool,
) -> str:
    """CURRENT / STALE / NOT_FRAMED / UNKNOWN from refresh time vs Delta history."""
    if not is_direct_lake:
        return "N/A"
    if fallback_reason_id == FALLBACK_REASON_NOT_FRAMED:
        return "NOT_FRAMED"
    if last_reframe is None or delta_commit is None:
        return "UNKNOWN"
    if delta_commit > last_reframe:
        return "STALE"
    return "CURRENT"


def _error_row(
    *,
    workspace_name: str,
    workspace_id: str,
    model_name: str | None,
    model_id: str | None,
    sku: str | None,
    error_message: str,
    checked_at: datetime,
) -> dict[str, Any]:
    """One result row for a workspace/model failure (other models still run)."""
    row = {column: None for column in RESULT_COLUMNS}
    row.update(
        {
            "workspace_name": workspace_name,
            "workspace_id": workspace_id,
            "model_name": model_name,
            "model_id": model_id,
            "sku": sku,
            "guardrail_status": "ERROR",
            "framing_status": "ERROR",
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
    sku: str | None,
    limits: dict[str, int | None],
    config: CheckConfig,
    stats_cache: SourceStatsCache,
    checked_at: datetime,
) -> list[dict[str, Any]]:
    """Inspect one Direct Lake model read-only; return one report row per table.

    TOM is opened with ``readonly=True`` so this never refreshes or reframes.
    Stats and framing use the source **Lakehouse** item in OneLake. The SQL
    analytics endpoint can host views/RLS that force DirectQuery fallback and
    has no Delta log, so it is not used as the source of files/rows/history.
    """
    rows: list[dict[str, Any]] = []

    # Read-only TOM: never refresh, reframe, or persist model changes.
    with connect_semantic_model(
        dataset=model_id, workspace=workspace_id, readonly=True
    ) as tom:
        if not tom.is_direct_lake():
            print(f"  Skipping '{model_name}' (not Direct Lake).")
            return rows

        behavior = _enum_name(getattr(tom.model, "DirectLakeBehavior", None))
        model_last_processed = _to_utc_datetime(getattr(tom.model, "LastProcessed", None))

        sources: list[dict[str, Any]] = []
        try:
            sources = list(tom.get_direct_lake_sources() or [])
        except Exception as exc:
            print(f"  get_direct_lake_sources failed for '{model_name}': {exc}")

        fallback_df = pd.DataFrame()
        try:
            fallback_df = check_fallback_reason(dataset=model_id, workspace=workspace_id)
        except Exception as exc:
            print(f"  check_fallback_reason failed for '{model_name}': {exc}")
        fallback_by_table = _fallback_lookup(fallback_df)

        model_size_bytes = None
        try:
            model_size_bytes = labs.get_semantic_model_size(
                dataset=model_id, workspace=workspace_id
            )
        except Exception as exc:
            print(f"  get_semantic_model_size failed for '{model_name}': {exc}")

        model_size_usage = _usage_pct(model_size_bytes, limits.get("model_size_limit_bytes"))

        for table in tom.model.Tables:
            table_name = str(table.Name)
            source_info = _table_source_from_tom(table)
            source = _resolve_source(source_info.get("expression_name"), sources)
            source_type = source.get("itemType")
            source_item = source.get("itemName") or source.get("itemId")
            source_item_id = source.get("itemId")
            source_workspace = source.get("workspaceName")
            source_workspace_id = source.get("workspaceId")
            source_workspace_ref = source_workspace_id or source.get("workspaceName")
            uses_sql_endpoint = source.get("usesSqlEndpoint")
            source_schema = source_info.get("source_schema")
            source_table = source_info.get("source_table") or table_name
            is_direct_lake = bool(source_info.get("is_direct_lake"))
            last_reframe = source_info.get("last_reframe") or model_last_processed

            reason_id, reason_detail = fallback_by_table.get(
                _normalize_name(table_name), (None, None)
            )

            row_count = parquet_files = row_groups = table_size_bytes = None
            location = None
            delta_commit = None
            listing_note = None
            delta_stats: dict[str, Any] = {}

            # Stats/history need the Lakehouse item (OneLake Delta), not the SQL
            # analytics endpoint. usesSqlEndpoint still appears on the row so
            # operators can see fallback risk from views/RLS.
            if is_direct_lake and source_type == "Lakehouse" and source_item and source_workspace_ref:
                lh_tables = stats_cache.lakehouse_tables(
                    str(source_item), str(source_workspace_ref)
                )
                listing_note = stats_cache.listing_note(
                    str(source_item), str(source_workspace_ref)
                )
                lh_row = _match_lakehouse_row(lh_tables, source_schema, source_table)
                if lh_row is not None:
                    row_count = _as_optional_int(_first_present(lh_row, "Row Count"))
                    parquet_files = _as_optional_int(_first_present(lh_row, "Files"))
                    row_groups = _as_optional_int(_first_present(lh_row, "Row Groups"))
                    table_size_bytes = _as_optional_int(_first_present(lh_row, "Table Size"))
                    location = _first_present(lh_row, "Location")
                    if location is not None and pd.isna(location):
                        location = None
                ws_id, lh_id = _resolve_workspace_lakehouse_ids(
                    str(source_item_id or source_item),
                    str(source_workspace_id or source_workspace_ref),
                )
                delta_stats = stats_cache.delta_stats(
                    workspace_id=ws_id or (
                        str(source_workspace_id) if source_workspace_id else None
                    ),
                    lakehouse_id=lh_id or (
                        str(source_item_id) if source_item_id else None
                    ),
                    schema_name=source_schema,
                    table_name=str(source_table),
                    location=None if location is None else str(location),
                )
                if parquet_files is None:
                    parquet_files = _as_optional_int(delta_stats.get("parquet_files"))
                if row_groups is None:
                    row_groups = _as_optional_int(delta_stats.get("row_groups"))
                if row_count is None:
                    row_count = _as_optional_int(delta_stats.get("row_count"))
                if table_size_bytes is None:
                    table_size_bytes = _as_optional_int(delta_stats.get("table_size_bytes"))
                delta_commit = delta_stats.get("last_commit")
            elif is_direct_lake:
                # Warehouse / SQL-endpoint-only / missing ids: no Delta log to read.
                listing_note = "Direct Lake source is not a Lakehouse or source ids are missing"

            parquet_pct = _usage_pct(parquet_files, limits.get("parquet_files_limit"))
            row_group_pct = _usage_pct(row_groups, limits.get("row_groups_limit"))
            row_pct = _usage_pct(row_count, limits.get("row_count_limit"))
            if is_direct_lake:
                guardrail_status = _guardrail_status(
                    [parquet_pct, row_group_pct, row_pct, model_size_usage],
                    warn_pct=config.warn_pct,
                    critical_pct=config.critical_pct,
                )
            else:
                guardrail_status = "N/A"

            framing_status = _framing_status(
                reason_id, last_reframe, delta_commit, is_direct_lake
            )
            limits_ok = any(
                limits.get(key) is not None
                for key in (
                    "parquet_files_limit",
                    "row_groups_limit",
                    "row_count_limit",
                    "model_size_limit_bytes",
                )
            )
            row_note = _primary_note(
                is_direct_lake=is_direct_lake,
                guardrail_status=guardrail_status,
                framing_status=framing_status,
                limits_ok=limits_ok,
                parquet_files=parquet_files,
                row_count=row_count,
                row_groups=row_groups,
                last_reframe=last_reframe,
                delta_commit=delta_commit,
                listing_failed=bool(listing_note),
            )

            rows.append(
                {
                    "workspace_name": workspace_name,
                    "workspace_id": workspace_id,
                    "model_name": model_name,
                    "model_id": model_id,
                    "sku": sku,
                    "direct_lake_behavior": behavior,
                    "table_name": table_name,
                    "partition_mode": source_info.get("partition_mode"),
                    "source_type": source_type,
                    "source_workspace": source_workspace,
                    "source_item": source_item,
                    "source_schema": source_schema,
                    "source_table": source_table if is_direct_lake else None,
                    "uses_sql_endpoint": uses_sql_endpoint,
                    "fallback_reason_id": reason_id,
                    "fallback_reason": reason_detail,
                    "row_count": row_count,
                    "parquet_files": parquet_files,
                    "row_groups": row_groups,
                    "table_size_bytes": table_size_bytes,
                    "model_size_bytes": model_size_bytes,
                    "parquet_files_limit": limits.get("parquet_files_limit"),
                    "row_groups_limit": limits.get("row_groups_limit"),
                    "row_count_limit": limits.get("row_count_limit"),
                    "model_size_limit_bytes": limits.get("model_size_limit_bytes"),
                    "parquet_files_usage_pct": parquet_pct,
                    "row_groups_usage_pct": row_group_pct,
                    "row_count_usage_pct": row_pct,
                    "model_size_usage_pct": model_size_usage,
                    "guardrail_status": guardrail_status,
                    "last_reframe_utc": last_reframe,
                    "delta_last_commit_utc": delta_commit,
                    "framing_status": framing_status,
                    "error_message": None,
                    "note": row_note,
                    "checked_at_utc": checked_at,
                }
            )

    return rows


def _unique_notes(series: pd.Series, limit: int = 4) -> list[str]:
    """First unique non-empty note strings (keeps the Hint line short)."""
    values: list[str] = []
    if series is None:
        return values
    for raw in series.dropna().tolist():
        text = str(raw).strip()
        if text and text not in values:
            values.append(text)
        if len(values) >= limit:
            break
    return values


# ---------------------------------------------------------------------------
# Summary / hint
# ---------------------------------------------------------------------------


def print_summary(
    report_df: pd.DataFrame,
    *,
    lxml_ok: bool = True,
    spark_ok: bool = True,
    lakehouse_ok: bool = True,
    details: list[str] | None = None,
) -> None:
    """Print counts, not-evaluated totals, a context-aware Hint, and Details once.

    The attach-lakehouse hint is only shown when framing was not evaluated and
    this notebook has no default lakehouse. Framing that already succeeded via
    Spark/Delta history must not ask the operator to attach a lakehouse.
    """
    print("\n=== Direct Lake fallback & framing check ===")
    if report_df.empty:
        print("No Direct Lake tables were found.")
        return

    models = report_df[["workspace_name", "model_name"]].drop_duplicates()
    errors = report_df[report_df["error_message"].notna()]
    fallback_risk = report_df[
        report_df["fallback_reason_id"].notna() & (report_df["fallback_reason_id"] != 0)
    ]
    print(
        f"Workspaces: {report_df['workspace_name'].nunique()} | "
        f"Direct Lake models: {len(models)} | "
        f"Tables: {len(report_df)}"
    )
    print(
        f"Fallback risk (reason id != 0): {len(fallback_risk)} | "
        f"WARN: {(report_df['guardrail_status'] == 'WARN').sum()} | "
        f"CRITICAL: {(report_df['guardrail_status'] == 'CRITICAL').sum()}"
    )
    not_eval_guardrails = int((report_df["guardrail_status"] == "UNKNOWN").sum())
    not_eval_framing = int((report_df["framing_status"] == "UNKNOWN").sum())
    print(
        f"Stale framing: {(report_df['framing_status'] == 'STALE').sum()} | "
        f"Not framed: {(report_df['framing_status'] == 'NOT_FRAMED').sum()} | "
        f"Errors: {len(errors)}"
    )
    print(
        f"Not evaluated: guardrails {not_eval_guardrails} | "
        f"framing {not_eval_framing}"
    )
    if not_eval_guardrails or not_eval_framing:
        hints: list[str] = []
        if not lxml_ok:
            hints.append(
                "install lxml (`%pip install semantic-link-labs lxml --q`)"
            )
        # Do not suggest attaching a lakehouse when framing already worked.
        if not_eval_framing and not spark_ok:
            hints.append(
                "Spark is unavailable; attach a lakehouse so Delta history can be read"
            )
        elif not_eval_framing and not lakehouse_ok:
            hints.append(
                "attach the source lakehouse as the notebook default lakehouse"
            )
        note_col = "note" if "note" in report_df.columns else None
        if note_col:
            if not_eval_guardrails:
                guardrail_notes = _unique_notes(
                    report_df.loc[
                        report_df["guardrail_status"] == "UNKNOWN", note_col
                    ]
                )
                if guardrail_notes:
                    hints.append("guardrails: " + " | ".join(guardrail_notes))
            if not_eval_framing:
                framing_notes = _unique_notes(
                    report_df.loc[report_df["framing_status"] == "UNKNOWN", note_col]
                )
                if framing_notes:
                    hints.append("framing: " + " | ".join(framing_notes))
        if hints:
            print("Hint: " + " | ".join(hints))
    if details:
        print("Details: " + " | ".join(details))

    preview_cols = [
        "workspace_name",
        "model_name",
        "table_name",
        "direct_lake_behavior",
        "fallback_reason",
        "parquet_files_usage_pct",
        "row_groups_usage_pct",
        "row_count_usage_pct",
        "guardrail_status",
        "framing_status",
        "note",
    ]
    present = [col for col in preview_cols if col in report_df.columns]
    try:
        display(report_df[present])  # noqa: F821  Fabric notebook builtin
    except NameError:
        print(report_df[present].to_string(index=False))


def write_report(report_df: pd.DataFrame, config: CheckConfig) -> None:
    """Optional write of the result DataFrame only; semantic models stay untouched."""
    if not config.write_output:
        return
    if report_df.empty:
        print("Output write skipped: result DataFrame is empty.")
        return
    mode = (config.output_write_mode or "append").lower()
    print(
        f"Writing {len(report_df)} row(s) to lakehouse table "
        f"'{config.output_table}' (mode={mode})."
    )
    labs.save_as_delta_table(
        dataframe=report_df,
        delta_table_name=config.output_table,
        write_mode=mode,
        merge_schema=True,
        lakehouse=config.output_lakehouse,
        workspace=config.output_workspace,
    )


def run_check(config: CheckConfig | None = None) -> pd.DataFrame:
    """Run the read-only check and return one pandas row per Direct Lake table.

    Never refreshes or reframes models. ``write_output`` is the only write, and
    it targets a monitoring table — not the semantic models under inspection.
    """
    cfg = config or CheckConfig()
    if cfg.critical_pct < cfg.warn_pct:
        raise ValueError("critical_pct must be greater than or equal to warn_pct.")

    checked_at = _now_utc()
    lxml_ok = _warn_if_lxml_missing()
    spark_ok = _try_spark() is not None
    lakehouse_ok = _default_lakehouse_present()
    print(
        f"Starting Direct Lake fallback & framing check at {checked_at.isoformat()}; "
        f"warn_pct={cfg.warn_pct}; critical_pct={cfg.critical_pct}; "
        f"write_output={cfg.write_output}."
    )

    rows: list[dict[str, Any]] = []
    stats_cache = SourceStatsCache(cfg)
    sku_cache: dict[str, str | None] = {}
    limit_cache: dict[str, dict[str, Any]] = {}

    workspaces = resolve_workspace_targets(cfg)
    if not workspaces:
        print("No workspaces could be resolved.")
        report_df = empty_report()
        print_summary(
            report_df,
            lxml_ok=lxml_ok,
            spark_ok=spark_ok,
            lakehouse_ok=lakehouse_ok,
            details=stats_cache.details,
        )
        return report_df

    for workspace_name, workspace_id in workspaces:
        print(f"\n=== Workspace: {workspace_name} ===")
        if workspace_id not in sku_cache:
            try:
                sku_cache[workspace_id] = get_sku_size(workspace_id)
            except Exception as exc:
                print(f"  get_sku_size failed: {exc}")
                sku_cache[workspace_id] = None
        sku = sku_cache[workspace_id]
        if sku not in limit_cache:
            limit_cache[sku or ""] = _guardrail_limits_from_sku(sku)
        limits = limit_cache[sku or ""]
        lookup_sku = limits.get("lookup_sku")
        source = limits.get("source")
        if limits.get("parquet_files_limit") is None and limits.get("note"):
            print(f"  Capacity SKU: {sku or 'unknown'} ({limits.get('note')})")
            stats_cache.add_detail(str(limits.get("note")))
        elif sku and lookup_sku and str(lookup_sku).upper() != str(sku).strip().upper():
            extra = f", source={source}" if source else ""
            print(f"  Capacity SKU: {sku} (guardrails from {lookup_sku}{extra})")
            if source:
                stats_cache.add_detail(f"guardrail source={source} for {lookup_sku}")
        else:
            extra = f" (source={source})" if source else ""
            print(f"  Capacity SKU: {sku or 'unknown'}{extra}")
            if source:
                stats_cache.add_detail(f"guardrail source={source}")

        try:
            models = list_workspace_models(workspace_id)
        except Exception as exc:
            message = f"list_datasets failed: {exc}"
            print(f"  {message}")
            rows.append(
                _error_row(
                    workspace_name=workspace_name,
                    workspace_id=workspace_id,
                    model_name=None,
                    model_id=None,
                    sku=sku,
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
                rows.extend(
                    inspect_model(
                        workspace_name=workspace_name,
                        workspace_id=workspace_id,
                        model_name=model_name,
                        model_id=model_id,
                        sku=sku,
                        limits=limits,
                        config=cfg,
                        stats_cache=stats_cache,
                        checked_at=checked_at,
                    )
                )
            except Exception as exc:
                message = str(exc)
                print(f"  Error inspecting '{model_name}': {message}")
                rows.append(
                    _error_row(
                        workspace_name=workspace_name,
                        workspace_id=workspace_id,
                        model_name=model_name,
                        model_id=model_id,
                        sku=sku,
                        error_message=message,
                        checked_at=checked_at,
                    )
                )
                if not cfg.continue_on_error:
                    raise

    report_df = pd.DataFrame(rows, columns=RESULT_COLUMNS) if rows else empty_report()
    print_summary(
        report_df,
        lxml_ok=lxml_ok,
        spark_ok=spark_ok,
        lakehouse_ok=lakehouse_ok,
        details=stats_cache.details,
    )
    write_report(report_df, cfg)
    return report_df


# Notebook entry point: produce report_df. Models are never modified.
report_df = run_check(CONFIG)

"""Direct Lake fallback, guardrail, and framing health check.

Read-only Microsoft Fabric notebook script. Discovers Direct Lake semantic
models in one or more workspaces, then reports per table:

* DirectLakeBehavior and DirectQuery fallback reason
* Guardrail utilisation (rows, Parquet files, row groups, model size)
  versus the workspace capacity SKU
* Framing freshness (last model/table refresh vs. latest Delta commit)

Defaults never modify semantic models. The only optional write is appending
the result DataFrame to a Lakehouse Delta table for monitoring.

Requires Semantic Link Labs and lxml in a Fabric notebook:

    %pip install semantic-link-labs lxml --q
"""

from __future__ import annotations

import math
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
from sempy_labs.lakehouse import get_lakehouse_tables
from sempy_labs.tom import connect_semantic_model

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
    "checked_at_utc",
]


@dataclass(frozen=True)
class CheckConfig:
    """Read-only defaults for the Direct Lake health check."""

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
)


def _warn_if_lxml_missing() -> None:
    """Non-fatal check: SKU guardrails and lakehouse stats need lxml."""
    try:
        import lxml  # noqa: F401
    except ImportError:
        print(
            "Warning: optional dependency 'lxml' is not installed. "
            "get_directlake_guardrails_for_sku and get_lakehouse_tables will fail, "
            "so guardrail usage and lakehouse stats stay UNKNOWN. "
            "Install with: %pip install semantic-link-labs lxml --q"
        )


def _now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def _normalize_name(value: Any) -> str:
    return str(value or "").strip().strip("`").lower()


def _pick_column(frame: pd.DataFrame, *candidates: str) -> str | None:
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
    lowered = {str(col).lower().replace(" ", ""): col for col in row.index}
    for candidate in candidates:
        key = candidate.lower().replace(" ", "")
        if key in lowered:
            return row[lowered[key]]
    return None


def _as_optional_int(value: Any) -> int | None:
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
    if actual is None or limit is None or limit <= 0:
        return None
    return round((float(actual) / float(limit)) * 100.0, 2)


def _guardrail_status(
    percentages: list[float | None],
    warn_pct: float,
    critical_pct: float,
) -> str:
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
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "nan"}:
        return None
    return text.split(".")[-1]


def empty_report() -> pd.DataFrame:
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


def _guardrail_limits_from_sku(sku: str | None) -> dict[str, int | None]:
    empty = {
        "parquet_files_limit": None,
        "row_groups_limit": None,
        "row_count_limit": None,
        "model_size_limit_bytes": None,
    }
    if not sku:
        return empty
    try:
        guardrail = get_directlake_guardrails_for_sku(sku)
    except Exception as exc:
        print(f"Could not load Direct Lake guardrails for SKU {sku}: {exc}")
        return empty
    if guardrail is None or guardrail.empty:
        print(f"No Direct Lake guardrail row found for SKU {sku}.")
        return empty

    def _flat_col(col: Any) -> str:
        if isinstance(col, tuple):
            col = " ".join(str(part) for part in col if part and str(part) != "nan")
        return str(col).replace("^1^", "").strip().lower()

    columns = {_flat_col(col): col for col in guardrail.columns}

    def _col_like(*needles: str) -> Any:
        for needle in needles:
            for name, original in columns.items():
                if needle in name:
                    return guardrail[original].iloc[0]
        return None

    parquet_limit = _parse_limit(_col_like("parquet files per table"))
    row_group_limit = _parse_limit(_col_like("row groups per table"))
    rows_millions = _parse_limit(_col_like("rows per table"))
    model_size_gb = _parse_limit(_col_like("max model size"))
    return {
        "parquet_files_limit": parquet_limit,
        "row_groups_limit": row_group_limit,
        "row_count_limit": None if rows_millions is None else rows_millions * 1_000_000,
        "model_size_limit_bytes": None if model_size_gb is None else model_size_gb * 1024**3,
    }


class SourceStatsCache:
    """Cache lakehouse stats and Delta commit times across tables/models."""

    def __init__(self) -> None:
        self._tables: dict[tuple[str, str], pd.DataFrame | None] = {}
        self._commits: dict[tuple[str, str, str, str], datetime | None] = {}

    def lakehouse_tables(self, lakehouse: str, workspace: str) -> pd.DataFrame | None:
        key = (_normalize_name(workspace), _normalize_name(lakehouse))
        if key not in self._tables:
            try:
                self._tables[key] = get_lakehouse_tables(
                    lakehouse=lakehouse,
                    workspace=workspace,
                    extended=True,
                    count_rows=True,
                )
            except Exception as exc:
                print(
                    f"  get_lakehouse_tables failed for '{lakehouse}' "
                    f"in '{workspace}': {exc}"
                )
                self._tables[key] = None
        return self._tables[key]

    def last_commit(
        self,
        lakehouse: str,
        workspace: str,
        schema_name: str | None,
        table_name: str,
        location: str | None,
    ) -> datetime | None:
        key = (
            _normalize_name(workspace),
            _normalize_name(lakehouse),
            _normalize_name(schema_name or "dbo"),
            _normalize_name(table_name),
        )
        if key not in self._commits:
            self._commits[key] = _delta_last_commit(
                schema_name=schema_name,
                table_name=table_name,
                location=location,
            )
        return self._commits[key]


def _try_spark() -> Any:
    try:
        from pyspark.sql import SparkSession

        return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    except Exception:
        return None


def _delta_last_commit(
    schema_name: str | None,
    table_name: str,
    location: str | None,
) -> datetime | None:
    """Latest Delta commit timestamp from Spark history or deltalake."""
    spark = _try_spark()
    candidates: list[str] = []
    if location:
        candidates.append(f"delta.`{location}`")
    quoted_table = f"`{table_name}`"
    if schema_name:
        candidates.append(f"`{schema_name}`.{quoted_table}")
    candidates.append(quoted_table)

    if spark is not None:
        for ident in candidates:
            try:
                history = spark.sql(f"DESCRIBE HISTORY {ident}")
                if "timestamp" in history.columns and history.take(1):
                    ts = history.orderBy(history["timestamp"].desc()).first()["timestamp"]
                    parsed = _to_utc_datetime(ts)
                    if parsed is not None:
                        return parsed
            except Exception:
                pass
            try:
                detail = spark.sql(f"DESCRIBE DETAIL {ident}").first()
                if detail is not None:
                    payload = detail.asDict() if hasattr(detail, "asDict") else {}
                    parsed = _to_utc_datetime(
                        payload.get("lastModified") or payload.get("createdAt")
                    )
                    if parsed is not None:
                        return parsed
            except Exception:
                pass

    if location:
        try:
            from deltalake import DeltaTable

            history = DeltaTable(location).history(limit=1)
            if history:
                parsed = _to_utc_datetime(history[0].get("timestamp"))
                if parsed is not None:
                    return parsed
        except Exception:
            pass
    return None


def _match_lakehouse_row(
    tables: pd.DataFrame | None,
    schema_name: str | None,
    table_name: str,
) -> pd.Series | None:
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
    if not sources:
        return {}
    if expression_name:
        for source in sources:
            if str(source.get("expressionName") or "") == expression_name:
                return source
    if len(sources) == 1:
        return sources[0]
    return {}


def _framing_status(
    fallback_reason_id: int | None,
    last_reframe: datetime | None,
    delta_commit: datetime | None,
    is_direct_lake: bool,
) -> str:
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
    rows: list[dict[str, Any]] = []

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
            source_workspace = source.get("workspaceName")
            source_workspace_ref = source.get("workspaceId") or source.get("workspaceName")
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

            if is_direct_lake and source_type == "Lakehouse" and source_item and source_workspace_ref:
                lh_tables = stats_cache.lakehouse_tables(str(source_item), str(source_workspace_ref))
                lh_row = _match_lakehouse_row(lh_tables, source_schema, source_table)
                if lh_row is not None:
                    row_count = _as_optional_int(_first_present(lh_row, "Row Count"))
                    parquet_files = _as_optional_int(_first_present(lh_row, "Files"))
                    row_groups = _as_optional_int(_first_present(lh_row, "Row Groups"))
                    table_size_bytes = _as_optional_int(_first_present(lh_row, "Table Size"))
                    location = _first_present(lh_row, "Location")
                    if location is not None and pd.isna(location):
                        location = None
                delta_commit = stats_cache.last_commit(
                    lakehouse=str(source_item),
                    workspace=str(source_workspace_ref),
                    schema_name=source_schema,
                    table_name=str(source_table),
                    location=None if location is None else str(location),
                )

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
                    "framing_status": _framing_status(
                        reason_id, last_reframe, delta_commit, is_direct_lake
                    ),
                    "error_message": None,
                    "checked_at_utc": checked_at,
                }
            )

    return rows


def print_summary(report_df: pd.DataFrame) -> None:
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
        print(
            "Hint: install lxml (`%pip install semantic-link-labs lxml --q`) "
            "and attach the source lakehouse as the notebook default lakehouse "
            "so SKU guardrails and Delta commit timestamps can be evaluated."
        )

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
    ]
    present = [col for col in preview_cols if col in report_df.columns]
    try:
        display(report_df[present])  # noqa: F821  Fabric notebook builtin
    except NameError:
        print(report_df[present].to_string(index=False))


def write_report(report_df: pd.DataFrame, config: CheckConfig) -> None:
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
    cfg = config or CheckConfig()
    if cfg.critical_pct < cfg.warn_pct:
        raise ValueError("critical_pct must be greater than or equal to warn_pct.")

    checked_at = _now_utc()
    _warn_if_lxml_missing()
    print(
        f"Starting Direct Lake fallback & framing check at {checked_at.isoformat()}; "
        f"warn_pct={cfg.warn_pct}; critical_pct={cfg.critical_pct}; "
        f"write_output={cfg.write_output}."
    )

    rows: list[dict[str, Any]] = []
    stats_cache = SourceStatsCache()
    sku_cache: dict[str, str | None] = {}
    limit_cache: dict[str, dict[str, int | None]] = {}

    workspaces = resolve_workspace_targets(cfg)
    if not workspaces:
        print("No workspaces could be resolved.")
        report_df = empty_report()
        print_summary(report_df)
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
        print(f"  Capacity SKU: {sku or 'unknown'}")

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
    print_summary(report_df)
    write_report(report_df, cfg)
    return report_df


report_df = run_check(CONFIG)

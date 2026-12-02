"""Automated Delta table maintenance for Microsoft Fabric Lakehouses.

Discovers Delta tables in the attached Lakehouse, then runs OPTIMIZE
(with optional V-Order) and VACUUM. Defaults are production-safe:
dry-run is on, and VACUUM retention is 168 hours (7 days).

Run this file in a Fabric notebook or Spark job definition with a
Lakehouse attached as the default. Adjust MaintenanceConfig before
the first live run.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

MIN_SAFE_VACUUM_HOURS = 168
VIEW_TABLE_TYPES = {"VIEW", "TEMPORARY"}


@dataclass(frozen=True)
class MaintenanceConfig:
    """Production-safe defaults for Lakehouse Delta table maintenance."""

    dry_run: bool = True
    enable_vorder: bool = True
    vacuum_retention_hours: int = 168
    schema_name: str | None = None
    include_tables: tuple[str, ...] = ()
    exclude_tables: tuple[str, ...] = ()
    continue_on_error: bool = True
    allow_short_retention: bool = False


@dataclass(frozen=True)
class MaintenanceResult:
    table_name: str
    action: str
    status: str
    files_added: int | None = None
    files_removed: int | None = None
    duration_seconds: float = 0.0
    error_message: str | None = None


def quote_ident(name: str) -> str:
    """Quote a Spark SQL identifier, including names with special characters."""
    return "`" + name.replace("`", "``") + "`"


def qualify_table_name(table_name: str, schema_name: str | None) -> str:
    if schema_name:
        return f"{quote_ident(schema_name)}.{quote_ident(table_name)}"
    return quote_ident(table_name)


def _normalize_name(name: str) -> str:
    return name.strip().strip("`").lower()


def _name_candidates(table_name: str, schema_name: str | None) -> set[str]:
    candidates = {_normalize_name(table_name)}
    if schema_name:
        candidates.add(_normalize_name(f"{schema_name}.{table_name}"))
    return candidates


def _matches_name_filter(
    table_name: str,
    schema_name: str | None,
    names: tuple[str, ...],
) -> bool:
    if not names:
        return False
    filters = {_normalize_name(item) for item in names}
    return bool(_name_candidates(table_name, schema_name) & filters)


def get_spark() -> SparkSession:
    """Reuse the Fabric notebook session, or create one in a Spark job."""
    return SparkSession.builder.getOrCreate()


def validate_vacuum_retention(config: MaintenanceConfig) -> None:
    if config.vacuum_retention_hours < 0:
        raise ValueError("vacuum_retention_hours must be greater than or equal to 0.")

    if config.vacuum_retention_hours < MIN_SAFE_VACUUM_HOURS and not config.allow_short_retention:
        raise ValueError(
            f"vacuum_retention_hours={config.vacuum_retention_hours} is below the "
            f"{MIN_SAFE_VACUUM_HOURS}-hour (7-day) safety threshold. Increase the "
            "retention period, or set allow_short_retention=True only after confirming "
            "that concurrent readers, writers, and time travel no longer need older files."
        )


def configure_vorder(spark: SparkSession, enable_vorder: bool) -> None:
    """Set session-level V-Order for current and older Fabric Spark runtimes.

    Fabric runtime 1.3+ uses spark.sql.parquet.vorder.default. Older runtimes
    used spark.sql.parquet.vorder.enabled. OPTIMIZE ... VORDER still forces
    V-Order on rewritten files regardless of these settings.
    """
    flag = "true" if enable_vorder else "false"
    spark.conf.set("spark.sql.parquet.vorder.default", flag)
    try:
        spark.conf.set("spark.sql.parquet.vorder.enabled", flag)
    except Exception as exc:
        print(
            "Note: spark.sql.parquet.vorder.enabled is not available in this runtime "
            f"({exc}). Using spark.sql.parquet.vorder.default and OPTIMIZE VORDER instead."
        )


def configure_vacuum_safety(spark: SparkSession, config: MaintenanceConfig) -> None:
    if config.vacuum_retention_hours < MIN_SAFE_VACUUM_HOURS and config.allow_short_retention:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        print(
            "WARNING: Delta retentionDurationCheck is disabled because "
            f"vacuum_retention_hours={config.vacuum_retention_hours} is below "
            f"{MIN_SAFE_VACUUM_HOURS} hours."
        )


def _as_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    if hasattr(value, "asDict"):
        return value.asDict(recursive=True)
    if isinstance(value, dict):
        return value
    return {}


def _first_int(metrics: dict[str, Any], *keys: str) -> int | None:
    for key in keys:
        if key not in metrics or metrics[key] is None:
            continue
        nested = metrics[key]
        if isinstance(nested, dict):
            nested_value = _first_int(
                nested,
                "numFilesAdded",
                "numFilesRemoved",
                "totalFiles",
                "numFiles",
            )
            if nested_value is not None:
                return nested_value
            continue
        try:
            return int(nested)
        except (TypeError, ValueError):
            continue
    return None


def parse_optimize_metrics(result_df: DataFrame) -> tuple[int | None, int | None]:
    """Extract files added/removed from an OPTIMIZE result DataFrame."""
    if result_df is None or not result_df.take(1):
        return 0, 0

    row = result_df.first()
    payload = row.asDict(recursive=True)
    metrics = _as_dict(payload.get("metrics", payload))

    files_added = _first_int(metrics, "numFilesAdded", "filesAdded", "numAddedFiles")
    files_removed = _first_int(metrics, "numFilesRemoved", "filesRemoved", "numRemovedFiles")

    if files_added is None and "numFilesAdded" in payload:
        files_added = _first_int(payload, "numFilesAdded")
    if files_removed is None and "numFilesRemoved" in payload:
        files_removed = _first_int(payload, "numFilesRemoved")

    return files_added, files_removed


def parse_vacuum_metrics(result_df: DataFrame) -> int | None:
    """Count files reported by VACUUM or VACUUM DRY RUN."""
    if result_df is None:
        return None

    columns = set(result_df.columns)
    if "metrics" in columns:
        row = result_df.first()
        if row is None:
            return 0
        metrics = _as_dict(row.asDict(recursive=True).get("metrics"))
        value = _first_int(
            metrics,
            "numFilesRemoved",
            "numDeletedFiles",
            "numFilesDeleted",
            "filesDeleted",
        )
        if value is not None:
            return value

    for column in ("num_files_deleted", "numFilesRemoved", "numDeletedFiles"):
        if column in columns:
            value = result_df.agg(F.sum(F.col(column))).first()
            return int(value[0] or 0) if value is not None else 0

    return int(result_df.count())


def is_delta_table(spark: SparkSession, qualified_name: str) -> bool:
    """Return True when DESCRIBE DETAIL reports format=delta."""
    try:
        detail_rows = spark.sql(f"DESCRIBE DETAIL {qualified_name}").collect()
    except Exception:
        return False
    if not detail_rows:
        return False
    return str(detail_rows[0]["format"]).strip().lower() == "delta"


def discover_delta_tables(spark: SparkSession, config: MaintenanceConfig) -> list[str]:
    """List Delta tables in the attached Lakehouse via spark.catalog.

    Views, temporary tables, and non-Delta tables are excluded. When
    include_tables is set, only matching names are kept. exclude_tables
    is always applied.
    """
    catalog_tables = (
        spark.catalog.listTables(config.schema_name)
        if config.schema_name
        else spark.catalog.listTables()
    )

    discovered: list[str] = []
    skipped_non_delta = 0

    for table in catalog_tables:
        table_type = (getattr(table, "tableType", "") or "").upper()
        if getattr(table, "isTemporary", False) or table_type in VIEW_TABLE_TYPES:
            continue

        table_schema = config.schema_name or getattr(table, "database", None) or None
        if config.include_tables and not _matches_name_filter(
            table.name, table_schema, config.include_tables
        ):
            continue
        if config.exclude_tables and _matches_name_filter(
            table.name, table_schema, config.exclude_tables
        ):
            continue

        qualified_name = qualify_table_name(table.name, table_schema)
        if not is_delta_table(spark, qualified_name):
            skipped_non_delta += 1
            continue
        discovered.append(qualified_name)

    print(
        f"Discovered {len(discovered)} Delta table(s) "
        f"(schema={config.schema_name or 'default'}; "
        f"skipped_non_delta={skipped_non_delta})."
    )
    return discovered


def run_sql(spark: SparkSession, statement: str) -> DataFrame | None:
    print(f"SQL> {statement}")
    return spark.sql(statement)


def maintain_table(
    spark: SparkSession,
    table_name: str,
    config: MaintenanceConfig,
) -> list[MaintenanceResult]:
    results: list[MaintenanceResult] = []
    optimize_clause = " VORDER" if config.enable_vorder else ""
    vacuum_suffix = " DRY RUN" if config.dry_run else ""

    optimize_sql = f"OPTIMIZE {table_name}{optimize_clause}"
    vacuum_sql = (
        f"VACUUM {table_name} RETAIN {int(config.vacuum_retention_hours)} HOURS{vacuum_suffix}"
    )

    if config.dry_run:
        results.append(
            MaintenanceResult(
                table_name=table_name,
                action="OPTIMIZE",
                status="dry_run",
                error_message=f"Would run: {optimize_sql}",
            )
        )
        started = time.perf_counter()
        try:
            vacuum_df = run_sql(spark, vacuum_sql)
            files_removed = parse_vacuum_metrics(vacuum_df) if vacuum_df is not None else None
            results.append(
                MaintenanceResult(
                    table_name=table_name,
                    action="VACUUM",
                    status="dry_run",
                    files_removed=files_removed,
                    duration_seconds=round(time.perf_counter() - started, 3),
                    error_message=f"Would run: VACUUM {table_name} RETAIN "
                    f"{int(config.vacuum_retention_hours)} HOURS",
                )
            )
        except Exception as exc:
            results.append(
                MaintenanceResult(
                    table_name=table_name,
                    action="VACUUM",
                    status="error",
                    duration_seconds=round(time.perf_counter() - started, 3),
                    error_message=str(exc),
                )
            )
            if not config.continue_on_error:
                raise
        return results

    started = time.perf_counter()
    try:
        optimize_df = run_sql(spark, optimize_sql)
        files_added, files_removed = parse_optimize_metrics(optimize_df)
        results.append(
            MaintenanceResult(
                table_name=table_name,
                action="OPTIMIZE",
                status="success",
                files_added=files_added,
                files_removed=files_removed,
                duration_seconds=round(time.perf_counter() - started, 3),
            )
        )
    except Exception as exc:
        results.append(
            MaintenanceResult(
                table_name=table_name,
                action="OPTIMIZE",
                status="error",
                duration_seconds=round(time.perf_counter() - started, 3),
                error_message=str(exc),
            )
        )
        if not config.continue_on_error:
            raise

    started = time.perf_counter()
    try:
        vacuum_df = run_sql(spark, vacuum_sql)
        files_removed = parse_vacuum_metrics(vacuum_df) if vacuum_df is not None else None
        results.append(
            MaintenanceResult(
                table_name=table_name,
                action="VACUUM",
                status="success",
                files_removed=files_removed,
                duration_seconds=round(time.perf_counter() - started, 3),
            )
        )
    except Exception as exc:
        results.append(
            MaintenanceResult(
                table_name=table_name,
                action="VACUUM",
                status="error",
                duration_seconds=round(time.perf_counter() - started, 3),
                error_message=str(exc),
            )
        )
        if not config.continue_on_error:
            raise

    return results


SUMMARY_SCHEMA = T.StructType(
    [
        T.StructField("table_name", T.StringType(), False),
        T.StructField("action", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("files_added", T.LongType(), True),
        T.StructField("files_removed", T.LongType(), True),
        T.StructField("duration_seconds", T.DoubleType(), False),
        T.StructField("error_message", T.StringType(), True),
    ]
)


def results_to_dataframe(spark: SparkSession, results: list[MaintenanceResult]) -> DataFrame:
    rows = [
        (
            item.table_name,
            item.action,
            item.status,
            item.files_added,
            item.files_removed,
            float(item.duration_seconds),
            item.error_message,
        )
        for item in results
    ]
    return spark.createDataFrame(rows, schema=SUMMARY_SCHEMA)


def print_summary(summary_df: DataFrame) -> None:
    print("\n=== Delta table maintenance summary ===")
    summary_df.orderBy("table_name", "action").show(truncate=False)

    totals = (
        summary_df.groupBy("status")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.coalesce(F.col("files_added"), F.lit(0))).alias("files_added"),
            F.sum(F.coalesce(F.col("files_removed"), F.lit(0))).alias("files_removed"),
            F.round(F.sum("duration_seconds"), 3).alias("duration_seconds"),
        )
        .orderBy("status")
    )
    print("=== Totals by status ===")
    totals.show(truncate=False)


def run_maintenance(config: MaintenanceConfig | None = None) -> DataFrame:
    cfg = config or MaintenanceConfig()
    spark = get_spark()

    validate_vacuum_retention(cfg)
    configure_vorder(spark, cfg.enable_vorder)
    configure_vacuum_safety(spark, cfg)

    mode = "DRY-RUN" if cfg.dry_run else "LIVE"
    print(
        f"Starting Delta table maintenance ({mode}); "
        f"enable_vorder={cfg.enable_vorder}; "
        f"vacuum_retention_hours={cfg.vacuum_retention_hours}."
    )

    tables = discover_delta_tables(spark, cfg)
    results: list[MaintenanceResult] = []

    if not tables:
        print("No matching Delta tables found. Nothing to maintain.")
        summary_df = results_to_dataframe(spark, results)
        print_summary(summary_df)
        return summary_df

    for table_name in tables:
        print(f"\n--- {table_name} ---")
        try:
            results.extend(maintain_table(spark, table_name, cfg))
        except Exception as exc:
            results.append(
                MaintenanceResult(
                    table_name=table_name,
                    action="MAINTENANCE",
                    status="error",
                    error_message=str(exc),
                )
            )
            if not cfg.continue_on_error:
                summary_df = results_to_dataframe(spark, results)
                print_summary(summary_df)
                raise

    summary_df = results_to_dataframe(spark, results)
    print_summary(summary_df)
    return summary_df


# Adjust this config before a live run. Keep dry_run=True until the plan looks correct.
CONFIG = MaintenanceConfig(
    dry_run=True,
    enable_vorder=True,
    vacuum_retention_hours=168,
    schema_name=None,  # e.g. "dbo" on schema-enabled Lakehouses
    include_tables=(),  # e.g. ("fact_sales", "dbo.dim_date")
    exclude_tables=(),  # e.g. ("staging_tmp",)
    continue_on_error=True,
    allow_short_retention=False,
)

summary_df = run_maintenance(CONFIG)

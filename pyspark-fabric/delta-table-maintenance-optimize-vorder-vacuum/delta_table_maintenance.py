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
import re
import time
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.types import ArrayType

MIN_SAFE_VACUUM_HOURS = 168
VIEW_TABLE_TYPES = {"VIEW", "TEMPORARY"}
DEFAULT_OPTIMIZE_MIN_FILE_COUNT = 10
DEFAULT_OPTIMIZE_TARGET_FILE_BYTES = 128 * 1024 * 1024  # 128 MiB
DEFAULT_SMALL_FILE_BYTES = 32 * 1024 * 1024  # 32 MiB

# VACUUM DRY RUN / live log lines, e.g. "Found 12 files (4096 bytes) and directories..."
_VACUUM_SUMMARY_RE = re.compile(
    r"(?:Found|Deleted)\s+(\d+)\s+files?"
    r"(?:\s+and(?:/or)?\s+directories?)?"
    r"(?:\s+\((\d+)\s+bytes\))?",
    re.IGNORECASE,
)
_PATH_COLUMN_NAMES = ("path", "value", "file", "filename", "file_path", "filepath")
_SIZE_COLUMN_NAMES = ("size", "length", "bytes", "sizeinbytes", "size_in_bytes", "filesize")
_COUNT_COLUMN_NAMES = (
    "num_files_deleted",
    "numfilesremoved",
    "numdeletedfiles",
    "numfilesdeleted",
    "filesdeleted",
    "objectsdeleted",
)
_BYTES_METRIC_KEYS = (
    "sizeOfDataToDelete",
    "bytesRemoved",
    "numBytesRemoved",
    "deletedBytes",
    "totalSize",
)
# Directory names VACUUM DRY RUN may list that are not stale Delta data files.
# On Fabric, DRY RUN can return the OneLake/Iceberg `metadata` folder.
_NON_DATA_DIR_NAMES = frozenset({"metadata", "_delta_log", "_symlink_format_manifest"})
_DATA_FILE_EXTENSIONS = (".parquet", ".bin")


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
    optimize_min_file_count: int = DEFAULT_OPTIMIZE_MIN_FILE_COUNT
    optimize_target_file_bytes: int = DEFAULT_OPTIMIZE_TARGET_FILE_BYTES
    small_file_bytes: int = DEFAULT_SMALL_FILE_BYTES


@dataclass(frozen=True)
class TargetTable:
    """A Lakehouse table with a readable display name and a SQL identifier."""

    display_name: str
    sql_name: str


@dataclass(frozen=True)
class TableFileStats:
    num_files: int | None = None
    size_in_bytes: int | None = None
    avg_file_bytes: int | None = None
    num_small_files: int | None = None
    location: str | None = None


@dataclass(frozen=True)
class MaintenanceResult:
    table_name: str
    action: str
    status: str
    files_added: int | None = None
    files_removed: int | None = None
    bytes_removed: int | None = None
    num_files: int | None = None
    size_in_bytes: int | None = None
    avg_file_bytes: int | None = None
    num_small_files: int | None = None
    recommended: bool | None = None
    recommend_reason: str | None = None
    planned_command: str | None = None
    vacuum_note: str | None = None
    duration_seconds: float = 0.0
    error_message: str | None = None


@dataclass(frozen=True)
class VacuumParseResult:
    files_removed: int | None
    bytes_removed: int | None
    vacuum_note: str | None = None


def quote_ident(name: str) -> str:
    """Quote a Spark SQL identifier, including names with special characters."""
    return "`" + name.replace("`", "``") + "`"


def unquote_ident(name: str | None) -> str:
    if not name:
        return ""
    text = str(name).strip()
    if text.startswith("`") and text.endswith("`") and len(text) >= 2:
        text = text[1:-1]
    return text.replace("``", "`").strip()


def qualify_table_name(table_name: str, schema_name: str | None) -> str:
    if schema_name:
        return f"{quote_ident(schema_name)}.{quote_ident(table_name)}"
    return quote_ident(table_name)


def readable_table_name(table_name: str, schema_name: str | None) -> str:
    """Human-readable name for prints and summary_df (never a catalog qualifier)."""
    table = unquote_ident(table_name)
    schema = unquote_ident(schema_name) if schema_name else ""
    if schema:
        return f"{schema}.{table}"
    return table


def format_bytes(num: int | None) -> str:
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


def _normalize_name(name: str) -> str:
    return unquote_ident(name).lower()


def _normalize_location(location: str | None) -> str:
    if not location:
        return ""
    return str(location).strip().rstrip("/").lower()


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


def _to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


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
        parsed = _to_int(nested)
        if parsed is not None:
            return parsed
    return None


def _column_map(df: DataFrame) -> dict[str, str]:
    return {name.lower(): name for name in df.columns}


def _first_matching_column(colmap: dict[str, str], names: tuple[str, ...]) -> str | None:
    for name in names:
        if name.lower() in colmap:
            return colmap[name.lower()]
    return None


def looks_like_storage_path(value: str | None) -> bool:
    """True when a VACUUM result cell looks like a storage URI or filesystem path."""
    if not value or not isinstance(value, str):
        return False
    text = value.strip()
    if not text:
        return False
    lowered = text.lower()
    if lowered.startswith("found ") or lowered.startswith("deleted "):
        return False
    if "would run:" in lowered:
        return False
    return bool(
        "/" in text
        or "\\" in text
        or lowered.startswith(("abfss:", "abfs:", "file:", "wasbs:", "s3a:", "hdfs:", "dbfs:"))
        or lowered.endswith(_DATA_FILE_EXTENSIONS)
    )


def looks_like_data_file_name(path: str) -> bool:
    """Cheap name check used when Hadoop isFile is unavailable."""
    name = path.strip().rstrip("/").rsplit("/", 1)[-1].rsplit("\\", 1)[-1].lower()
    return name.endswith(_DATA_FILE_EXTENSIONS) or ".parquet" in name


def non_data_vacuum_path_reason(path: str, table_location: str | None = None) -> str | None:
    """Return a reason when a listed path is not a stale Delta data file.

    On Fabric, `VACUUM ... DRY RUN` can list the OneLake/Iceberg `metadata`
    folder (a directory under the table location) even when no data files
    would be deleted. Also drop the table root and `_delta_log` paths.
    """
    text = (path or "").strip()
    if not text:
        return "empty"
    normalized = _normalize_location(text)
    location = _normalize_location(table_location)
    if location and normalized == location:
        return "table root"
    if text.endswith("/") or text.endswith("\\"):
        return "directory"
    segments = [part for part in normalized.replace("\\", "/").split("/") if part]
    for segment in segments:
        name = segment.split("?")[0]
        if name in _NON_DATA_DIR_NAMES:
            return f"{name} folder"
    return None


def parse_vacuum_summary_text(text: str | None) -> tuple[int | None, int | None]:
    """Parse 'Found/Deleted N files (X bytes)...' messages. Ignore directory counts."""
    if not text or not isinstance(text, str):
        return None, None
    match = _VACUUM_SUMMARY_RE.search(text)
    if not match:
        return None, None
    files = int(match.group(1))
    bytes_removed = int(match.group(2)) if match.group(2) else None
    return files, bytes_removed


def count_files_in_vacuum_value(
    value: Any,
    table_location: str | None = None,
) -> tuple[int | None, int | None]:
    """Count files (and bytes, if present) listed in a single VACUUM result cell."""
    if value is None:
        return None, None
    if hasattr(value, "asDict"):
        value = value.asDict(recursive=True)

    if isinstance(value, (list, tuple, set)):
        files = 0
        bytes_total = 0
        has_bytes = False
        for item in value:
            nested_files, nested_bytes = count_files_in_vacuum_value(item, table_location)
            if nested_files:
                files += nested_files
            elif looks_like_storage_path(str(item)):
                files += 1
            if nested_bytes is not None:
                bytes_total += nested_bytes
                has_bytes = True
            elif isinstance(item, dict):
                size = _first_int(item, "size", "length", "bytes", "sizeInBytes", "fileSize")
                if size is not None:
                    bytes_total += size
                    has_bytes = True
        if files == 0 and not has_bytes:
            return None, None
        return files, (bytes_total if has_bytes else None)

    if isinstance(value, dict):
        files = _first_int(
            value,
            "numFilesRemoved",
            "numDeletedFiles",
            "numFilesDeleted",
            "filesDeleted",
            "objectsDeleted",
        )
        bytes_removed = _first_int(value, *_BYTES_METRIC_KEYS)
        for key in ("path", "paths", "files", "fileList", "deletedFiles"):
            if key in value:
                nested_files, nested_bytes = count_files_in_vacuum_value(
                    value[key], table_location
                )
                if nested_files is not None:
                    files = nested_files if files is None else files
                if nested_bytes is not None:
                    bytes_removed = nested_bytes if bytes_removed is None else bytes_removed
        if files is None and bytes_removed is None:
            return None, None
        return files, bytes_removed

    if isinstance(value, str):
        summary_files, summary_bytes = parse_vacuum_summary_text(value)
        if summary_files is not None:
            return summary_files, summary_bytes
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = None
        if parsed is not None and not isinstance(parsed, (int, float, str)):
            return count_files_in_vacuum_value(parsed, table_location)
        parts = [part.strip() for part in re.split(r"[\n\r;]+", value) if part.strip()]
        paths = [part for part in parts if looks_like_storage_path(part)]
        if len(paths) > 1:
            return len(paths), None
        if len(paths) == 1:
            return 1, None
        return None, None

    return None, None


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


def _sum_numeric_column(df: DataFrame, column: str) -> int | None:
    value = df.agg(F.sum(F.col(column))).first()
    if value is None or value[0] is None:
        return 0
    return int(value[0])


def _paths_from_cell(value: Any) -> list[str]:
    """Flatten a VACUUM result cell into storage paths (ignore summary text)."""
    if value is None:
        return []
    if hasattr(value, "asDict"):
        value = value.asDict(recursive=True)
    if isinstance(value, (list, tuple, set)):
        paths: list[str] = []
        for item in value:
            if isinstance(item, dict):
                nested = item.get("path") or item.get("file") or item.get("value")
                paths.extend(_paths_from_cell(nested if nested is not None else item))
            else:
                paths.extend(_paths_from_cell(item))
        return paths
    if isinstance(value, dict):
        paths = []
        for key in ("path", "paths", "files", "fileList", "deletedFiles", "value"):
            if key in value:
                paths.extend(_paths_from_cell(value[key]))
        return paths
    if isinstance(value, str):
        if parse_vacuum_summary_text(value)[0] is not None:
            return []
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = None
        if parsed is not None and not isinstance(parsed, (int, float, str)):
            return _paths_from_cell(parsed)
        parts = [part.strip() for part in re.split(r"[\n\r;]+", value) if part.strip()]
        return [part for part in parts if looks_like_storage_path(part)]
    return []


def collect_listed_vacuum_paths(result_df: DataFrame) -> list[str]:
    """Collect every path VACUUM / DRY RUN listed in the result DataFrame."""
    colmap = _column_map(result_df)
    path_column = _first_matching_column(colmap, _PATH_COLUMN_NAMES)
    paths: list[str] = []

    array_file_columns = [
        field.name
        for field in result_df.schema.fields
        if isinstance(field.dataType, ArrayType)
        and field.name.lower() in {*_PATH_COLUMN_NAMES, "paths", "files", "deletedfiles"}
    ]

    if path_column:
        for row in result_df.select(F.col(path_column).cast("string")).collect():
            paths.extend(_paths_from_cell(row[0]))
        return paths

    if array_file_columns:
        for row in result_df.select(*array_file_columns).collect():
            for value in row:
                paths.extend(_paths_from_cell(value))
        return paths

    for row in result_df.collect():
        payload = row.asDict(recursive=True)
        for value in payload.values():
            paths.extend(_paths_from_cell(value))
    return paths


def hadoop_file_info(spark: SparkSession, path: str) -> tuple[bool | None, int | None]:
    """Return (is_file, size_bytes) from the Hadoop FileSystem, or (None, None).

    Uses spark._jvm and the Spark Hadoop configuration. Callers must treat
    (None, None) as "unknown" and fall back to a path-based check.
    """
    try:
        jvm = getattr(spark, "_jvm", None)
        if jvm is None:
            return None, None
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        sc = spark.sparkContext
        jsc = getattr(sc, "_jsc", None)
        if jsc is None:
            return None, None
        fs = hadoop_path.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(hadoop_path):
            return None, None
        status = fs.getFileStatus(hadoop_path)
        is_file = bool(status.isFile())
        size = int(status.getLen()) if is_file else None
        return is_file, size
    except Exception:
        return None, None


def classify_vacuum_paths(
    spark: SparkSession | None,
    paths: list[str],
    table_location: str | None,
) -> tuple[list[str], list[int | None], list[str]]:
    """Split VACUUM-listed paths into data files vs excluded non-data paths.

    Path-based rules drop the table root, `_delta_log`, and folders such as
    `metadata`. Remaining paths are checked with Hadoop `isFile` when Spark
    is available; directories are excluded. If the FS call fails, only names
    that look like data files (`.parquet` / `.bin`) are counted.
    """
    data_files: list[str] = []
    data_sizes: list[int | None] = []
    excluded: list[str] = []

    for raw in paths:
        path = str(raw).strip()
        if not path:
            continue
        if non_data_vacuum_path_reason(path, table_location):
            excluded.append(path)
            continue

        is_file: bool | None = None
        size: int | None = None
        if spark is not None:
            is_file, size = hadoop_file_info(spark, path)

        if is_file is True:
            data_files.append(path)
            data_sizes.append(size)
            continue
        if is_file is False:
            excluded.append(path)
            continue
        # Hadoop FS unavailable or path missing: cheap name fallback.
        if looks_like_data_file_name(path):
            data_files.append(path)
            data_sizes.append(None)
        else:
            excluded.append(path)

    return data_files, data_sizes, excluded


def _vacuum_note(excluded: list[str], bytes_failed: bool) -> str | None:
    parts: list[str] = []
    if excluded:
        example = excluded[0]
        parts.append(f"Excluded {len(excluded)} non-data path(s) (e.g. {example}).")
    if bytes_failed:
        parts.append("bytes_removed unavailable (Hadoop FS size lookup failed).")
    return " ".join(parts) or None


def parse_vacuum_result(
    result_df: DataFrame | None,
    *,
    spark: SparkSession | None = None,
    table_location: str | None = None,
    dry_run: bool = True,
) -> VacuumParseResult:
    """Return data-file counts from VACUUM or VACUUM DRY RUN.

    Delta Lake DRY RUN lists one row per candidate path. On Fabric that list
    can be a single OneLake `metadata` directory rather than stale data files.
    Count only real data files; report excluded non-data paths in vacuum_note.
    Zero listed paths means nothing would be deleted.
    """
    if result_df is None:
        return VacuumParseResult(None, None)

    colmap = _column_map(result_df)
    size_column = _first_matching_column(colmap, _SIZE_COLUMN_NAMES)
    count_column = _first_matching_column(colmap, _COUNT_COLUMN_NAMES)
    bytes_from_column = _sum_numeric_column(result_df, size_column) if size_column else None

    listed_paths = collect_listed_vacuum_paths(result_df)
    if listed_paths:
        if not dry_run:
            only_root = all(
                non_data_vacuum_path_reason(path, table_location) == "table root"
                for path in listed_paths
            )
            if only_root:
                return VacuumParseResult(
                    None,
                    None,
                    "Live VACUUM result is the table location, not a deleted-file list.",
                )

        data_files, data_sizes, excluded = classify_vacuum_paths(
            spark, listed_paths, table_location
        )
        files_removed = len(data_files)
        bytes_failed = False
        if files_removed == 0:
            bytes_removed = 0
        elif size_column is not None:
            bytes_removed = bytes_from_column
        elif all(size is not None for size in data_sizes):
            bytes_removed = int(sum(size or 0 for size in data_sizes))
        else:
            bytes_removed = None
            bytes_failed = True
        return VacuumParseResult(
            files_removed,
            bytes_removed,
            _vacuum_note(excluded, bytes_failed),
        )

    sample = result_df.limit(1).collect()
    if not sample:
        return VacuumParseResult(0, 0)

    payload = sample[0].asDict(recursive=True)
    for value in payload.values():
        if isinstance(value, str):
            summary_files, summary_bytes = parse_vacuum_summary_text(value)
            if summary_files is not None:
                return VacuumParseResult(
                    summary_files,
                    summary_bytes if summary_bytes is not None else bytes_from_column,
                    "File count taken from the VACUUM summary message (no path list).",
                )

    if count_column:
        return VacuumParseResult(_sum_numeric_column(result_df, count_column), bytes_from_column)

    if "metrics" in payload:
        files, bytes_removed = count_files_in_vacuum_value(payload.get("metrics"), table_location)
        if files is not None:
            return VacuumParseResult(
                files, bytes_removed if bytes_removed is not None else bytes_from_column
            )

    if dry_run:
        return VacuumParseResult(0, 0)
    return VacuumParseResult(None, None)


def describe_table_stats(spark: SparkSession, sql_name: str) -> TableFileStats:
    """Cheap file-layout stats from DESCRIBE DETAIL (no directory listing)."""
    detail_rows = spark.sql(f"DESCRIBE DETAIL {sql_name}").collect()
    if not detail_rows:
        return TableFileStats()

    payload = detail_rows[0].asDict(recursive=True)
    num_files = _to_int(payload.get("numFiles"))
    size_in_bytes = _to_int(payload.get("sizeInBytes"))
    avg_file_bytes = (
        size_in_bytes // num_files if num_files and size_in_bytes is not None else None
    )
    location = payload.get("location")
    if location is not None:
        location = str(location)

    # Per-file small-file counts need a storage listing; only keep a DETAIL-provided value.
    num_small_files = _to_int(payload.get("numSmallFiles"))

    return TableFileStats(
        num_files=num_files,
        size_in_bytes=size_in_bytes,
        avg_file_bytes=avg_file_bytes,
        num_small_files=num_small_files,
        location=location,
    )


def recommend_optimize(
    stats: TableFileStats,
    config: MaintenanceConfig,
) -> tuple[bool, str]:
    """Recommend OPTIMIZE from DESCRIBE DETAIL averages — no extra I/O."""
    num_files = stats.num_files or 0
    avg = stats.avg_file_bytes
    small_files = stats.num_small_files

    if num_files <= 0:
        return False, "no data files"

    many_files = num_files >= config.optimize_min_file_count
    small_avg = avg is not None and avg < config.optimize_target_file_bytes
    many_small = small_files is not None and small_files >= config.optimize_min_file_count
    avg_below_small = avg is not None and avg < config.small_file_bytes

    reasons: list[str] = []
    if many_small:
        reasons.append(
            f"{small_files} small file(s) below {format_bytes(config.small_file_bytes)}"
        )
    if many_files and small_avg:
        extra = (
            f" (below small-file threshold {format_bytes(config.small_file_bytes)})"
            if avg_below_small
            else ""
        )
        reasons.append(
            f"{num_files} file(s), avg size {format_bytes(avg)} < target "
            f"{format_bytes(config.optimize_target_file_bytes)}{extra}"
        )

    if reasons:
        return True, "; ".join(reasons)

    if small_avg and not many_files:
        return (
            False,
            f"avg size {format_bytes(avg)} is below target "
            f"{format_bytes(config.optimize_target_file_bytes)}, but only {num_files} "
            f"file(s) (optimize_min_file_count={config.optimize_min_file_count})",
        )
    if many_files and not small_avg:
        return (
            False,
            f"{num_files} file(s), avg size {format_bytes(avg)} >= target "
            f"{format_bytes(config.optimize_target_file_bytes)}",
        )
    return False, f"{num_files} file(s), avg size {format_bytes(avg)}"


def is_delta_table(spark: SparkSession, qualified_name: str) -> bool:
    """Return True when DESCRIBE DETAIL reports format=delta."""
    try:
        detail_rows = spark.sql(f"DESCRIBE DETAIL {qualified_name}").collect()
    except Exception:
        return False
    if not detail_rows:
        return False
    return str(detail_rows[0]["format"]).strip().lower() == "delta"


def discover_delta_tables(spark: SparkSession, config: MaintenanceConfig) -> list[TargetTable]:
    """List Delta tables in the attached Lakehouse via spark.catalog.

    Views, temporary tables, and non-Delta tables are excluded. When
    include_tables is set, only matching names are kept. exclude_tables
    is always applied. SQL commands use the fully qualified name; prints
    and summary_df use a readable table or schema.table name.
    """
    catalog_tables = (
        spark.catalog.listTables(config.schema_name)
        if config.schema_name
        else spark.catalog.listTables()
    )

    discovered: list[TargetTable] = []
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

        sql_name = qualify_table_name(table.name, table_schema)
        if not is_delta_table(spark, sql_name):
            skipped_non_delta += 1
            continue
        discovered.append(
            TargetTable(
                display_name=readable_table_name(table.name, config.schema_name),
                sql_name=sql_name,
            )
        )

    print(
        f"Discovered {len(discovered)} Delta table(s) "
        f"(schema={config.schema_name or 'default'}; "
        f"skipped_non_delta={skipped_non_delta})."
    )
    return discovered


def run_sql(spark: SparkSession, statement: str) -> DataFrame | None:
    print(f"SQL> {statement}")
    return spark.sql(statement)


def _error_result(
    display_name: str,
    action: str,
    exc: BaseException,
    duration_seconds: float = 0.0,
) -> MaintenanceResult:
    return MaintenanceResult(
        table_name=display_name,
        action=action,
        status="error",
        duration_seconds=round(duration_seconds, 3),
        error_message=str(exc),
    )


def maintain_table(
    spark: SparkSession,
    table: TargetTable,
    config: MaintenanceConfig,
) -> list[MaintenanceResult]:
    results: list[MaintenanceResult] = []
    display_name = table.display_name
    sql_name = table.sql_name
    optimize_clause = " VORDER" if config.enable_vorder else ""
    vacuum_suffix = " DRY RUN" if config.dry_run else ""

    optimize_sql = f"OPTIMIZE {sql_name}{optimize_clause}"
    vacuum_live_sql = (
        f"VACUUM {sql_name} RETAIN {int(config.vacuum_retention_hours)} HOURS"
    )
    vacuum_sql = f"{vacuum_live_sql}{vacuum_suffix}"

    stats = TableFileStats()
    started_detail = time.perf_counter()
    try:
        stats = describe_table_stats(spark, sql_name)
    except Exception as exc:
        detail_seconds = round(time.perf_counter() - started_detail, 3)
        results.append(_error_result(display_name, "DESCRIBE DETAIL", exc, detail_seconds))
        if not config.continue_on_error:
            raise

    if config.dry_run:
        recommended, reason = recommend_optimize(stats, config)
        print(
            f"OPTIMIZE pre-check: num_files={stats.num_files}, "
            f"size={format_bytes(stats.size_in_bytes)}, "
            f"avg_file_size={format_bytes(stats.avg_file_bytes)}"
            + (
                f", num_small_files={stats.num_small_files}"
                if stats.num_small_files is not None
                else ""
            )
            + f"; recommended={recommended} ({reason})"
        )
        print(f"Would run: {optimize_sql}")
        results.append(
            MaintenanceResult(
                table_name=display_name,
                action="OPTIMIZE",
                status="dry_run",
                num_files=stats.num_files,
                size_in_bytes=stats.size_in_bytes,
                avg_file_bytes=stats.avg_file_bytes,
                num_small_files=stats.num_small_files,
                recommended=recommended,
                recommend_reason=reason,
                planned_command=optimize_sql,
                duration_seconds=round(time.perf_counter() - started_detail, 3),
            )
        )

        started = time.perf_counter()
        vacuum_df: DataFrame | None = None
        try:
            vacuum_df = run_sql(spark, vacuum_sql)
            if vacuum_df is not None:
                vacuum_df = vacuum_df.cache()
            vacuum = parse_vacuum_result(
                vacuum_df,
                spark=spark,
                table_location=stats.location,
                dry_run=True,
            )
            print(
                f"VACUUM dry-run: files_removed={vacuum.files_removed}"
                + (
                    f", bytes_removed={format_bytes(vacuum.bytes_removed)}"
                    if vacuum.bytes_removed is not None
                    else ", bytes_removed=n/a"
                )
                + (f"; {vacuum.vacuum_note}" if vacuum.vacuum_note else "")
            )
            results.append(
                MaintenanceResult(
                    table_name=display_name,
                    action="VACUUM",
                    status="dry_run",
                    files_removed=vacuum.files_removed,
                    bytes_removed=vacuum.bytes_removed,
                    planned_command=vacuum_live_sql,
                    vacuum_note=vacuum.vacuum_note,
                    duration_seconds=round(time.perf_counter() - started, 3),
                )
            )
        except Exception as exc:
            results.append(
                _error_result(
                    display_name, "VACUUM", exc, time.perf_counter() - started
                )
            )
            if not config.continue_on_error:
                raise
        finally:
            if vacuum_df is not None:
                try:
                    vacuum_df.unpersist()
                except Exception:
                    pass
        return results

    started = time.perf_counter()
    try:
        optimize_df = run_sql(spark, optimize_sql)
        files_added, files_removed = parse_optimize_metrics(optimize_df)
        results.append(
            MaintenanceResult(
                table_name=display_name,
                action="OPTIMIZE",
                status="success",
                files_added=files_added,
                files_removed=files_removed,
                num_files=stats.num_files,
                size_in_bytes=stats.size_in_bytes,
                avg_file_bytes=stats.avg_file_bytes,
                num_small_files=stats.num_small_files,
                duration_seconds=round(time.perf_counter() - started, 3),
            )
        )
    except Exception as exc:
        results.append(
            _error_result(display_name, "OPTIMIZE", exc, time.perf_counter() - started)
        )
        if not config.continue_on_error:
            raise

    started = time.perf_counter()
    vacuum_df = None
    try:
        vacuum_df = run_sql(spark, vacuum_sql)
        if vacuum_df is not None:
            vacuum_df = vacuum_df.cache()
        vacuum = parse_vacuum_result(
            vacuum_df,
            spark=spark,
            table_location=stats.location,
            dry_run=False,
        )
        results.append(
            MaintenanceResult(
                table_name=display_name,
                action="VACUUM",
                status="success",
                files_removed=vacuum.files_removed,
                bytes_removed=vacuum.bytes_removed,
                vacuum_note=vacuum.vacuum_note,
                duration_seconds=round(time.perf_counter() - started, 3),
            )
        )
    except Exception as exc:
        results.append(
            _error_result(display_name, "VACUUM", exc, time.perf_counter() - started)
        )
        if not config.continue_on_error:
            raise
    finally:
        if vacuum_df is not None:
            try:
                vacuum_df.unpersist()
            except Exception:
                pass

    return results


SUMMARY_SCHEMA = T.StructType(
    [
        T.StructField("table_name", T.StringType(), False),
        T.StructField("action", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("recommended", T.BooleanType(), True),
        T.StructField("recommend_reason", T.StringType(), True),
        T.StructField("num_files", T.LongType(), True),
        T.StructField("size_in_bytes", T.LongType(), True),
        T.StructField("avg_file_bytes", T.LongType(), True),
        T.StructField("num_small_files", T.LongType(), True),
        T.StructField("files_added", T.LongType(), True),
        T.StructField("files_removed", T.LongType(), True),
        T.StructField("bytes_removed", T.LongType(), True),
        T.StructField("planned_command", T.StringType(), True),
        T.StructField("vacuum_note", T.StringType(), True),
        T.StructField("duration_seconds", T.DoubleType(), False),
        T.StructField("error_message", T.StringType(), True),
    ]
)


def results_to_dataframe(spark: SparkSession, results: list[MaintenanceResult]) -> DataFrame:
    rows = [
        Row(
            table_name=item.table_name,
            action=item.action,
            status=item.status,
            recommended=item.recommended,
            recommend_reason=item.recommend_reason,
            num_files=item.num_files,
            size_in_bytes=item.size_in_bytes,
            avg_file_bytes=item.avg_file_bytes,
            num_small_files=item.num_small_files,
            files_added=item.files_added,
            files_removed=item.files_removed,
            bytes_removed=item.bytes_removed,
            planned_command=item.planned_command,
            vacuum_note=item.vacuum_note,
            duration_seconds=float(item.duration_seconds),
            error_message=item.error_message,
        )
        for item in results
    ]
    return spark.createDataFrame(rows, schema=SUMMARY_SCHEMA)


def _show_all_or_note_hidden(df: DataFrame, *, title: str, max_rows: int = 1000) -> None:
    """Show a DataFrame without Spark's silent 20-row default cap."""
    ordered = df
    total_rows = int(ordered.count())
    print(title)
    if total_rows <= 0:
        print("(0 rows)")
        return
    shown = min(total_rows, max_rows)
    ordered.show(n=shown, truncate=False)
    hidden = total_rows - shown
    if hidden > 0:
        print(f"... {hidden} more row(s) not shown (total {total_rows}).")
    elif total_rows > 20:
        print(f"(all {total_rows} row(s))")


def print_summary(summary_df: DataFrame) -> None:
    ordered = summary_df.orderBy("table_name", "action")
    _show_all_or_note_hidden(ordered, title="\n=== Delta table maintenance summary ===")

    totals = (
        summary_df.groupBy("status")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.coalesce(F.col("files_added"), F.lit(0))).alias("files_added"),
            F.sum(F.coalesce(F.col("files_removed"), F.lit(0))).alias("files_removed"),
            F.sum(F.coalesce(F.col("bytes_removed"), F.lit(0))).alias("bytes_removed"),
            F.round(F.sum("duration_seconds"), 3).alias("duration_seconds"),
        )
        .orderBy("status")
    )
    _show_all_or_note_hidden(totals, title="=== Totals by status ===")

    if "recommended" in summary_df.columns:
        optimize_plan = (
            summary_df.filter(
                (F.col("action") == "OPTIMIZE") & F.col("recommended").isNotNull()
            )
            .groupBy("recommended")
            .agg(F.count("*").alias("tables"))
            .orderBy("recommended")
        )
        _show_all_or_note_hidden(optimize_plan, title="=== OPTIMIZE recommendation ===")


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
        f"vacuum_retention_hours={cfg.vacuum_retention_hours}; "
        f"optimize_min_file_count={cfg.optimize_min_file_count}; "
        f"optimize_target_file_bytes={cfg.optimize_target_file_bytes}."
    )

    tables = discover_delta_tables(spark, cfg)
    results: list[MaintenanceResult] = []

    if not tables:
        print("No matching Delta tables found. Nothing to maintain.")
        summary_df = results_to_dataframe(spark, results)
        print_summary(summary_df)
        return summary_df

    for table in tables:
        print(f"\n--- {table.display_name} ---")
        try:
            results.extend(maintain_table(spark, table, cfg))
        except Exception as exc:
            results.append(_error_result(table.display_name, "MAINTENANCE", exc))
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
    optimize_min_file_count=DEFAULT_OPTIMIZE_MIN_FILE_COUNT,
    optimize_target_file_bytes=DEFAULT_OPTIMIZE_TARGET_FILE_BYTES,  # 128 MiB
    small_file_bytes=DEFAULT_SMALL_FILE_BYTES,  # 32 MiB
)

summary_df = run_maintenance(CONFIG)

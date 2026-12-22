"""Workspace-level surge protection audit for Microsoft Fabric capacities.

Read-only by default. Reads capacity and workspace surge protection settings
with Semantic Link Labs, validates them against target thresholds, and returns
one pandas findings DataFrame.

Writes run only when DRY_RUN is False and APPLY is True. The only write this
script performs is ``set_workspace_consumption_rules``. Capacity-level changes
are reported as a planned ``update_capacity_surge_protection`` call.

Requires capacity admin on the target Fabric capacity.

Install in a Fabric notebook before running this script:

    %pip install -U "semantic-link-labs>=0.19.0"
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Callable

import pandas as pd

# ---------------------------------------------------------------------------
# Parameters
# ---------------------------------------------------------------------------
# CAPACITY=None resolves to the capacity of the notebook workspace
# (or of the attached lakehouse, when one is attached).
CAPACITY = None
DRY_RUN = True  # keep True until the findings have been reviewed
APPLY = False  # opt-in write; both DRY_RUN=False and APPLY=True are required

TARGET_REJECTION_THRESHOLD = 75  # workspace CU % of capacity (1-100)
TARGET_BLOCK_DURATION_HOURS = 24
TARGET_BLOCK_INDEFINITELY = False
TARGET_CAPACITY_REJECTION_THRESHOLD = 75  # background operations (15-100)
TARGET_CAPACITY_RECOVERY_THRESHOLD = 25  # must be < rejection (6-99)
REQUIRE_MISSION_CRITICAL_WORKSPACE = True

FINDINGS_COLUMNS = ["check", "status", "current", "recommended", "detail"]

# Documented Semantic Link Labs 0.19.0 column titles. Lookups still match
# defensively (spaces / underscores / case) after printing df.columns.
_CAPACITY_STATE_COLS = ("State", "state")
_CAPACITY_REJECTION_COLS = ("Rejection Threshold", "rejectionThreshold")
_CAPACITY_RECOVERY_COLS = ("Recovery Threshold", "recoveryThreshold")
_BG_REJECTION_COLS = (
    "Rejection Threshold Percentage",
    "triggerThresholdPercentage",
    "Rejection Threshold",
)
_BG_RECOVERY_COLS = (
    "Recovery Threshold Percentage",
    "recoveryThresholdPercentage",
    "Recovery Threshold",
)
_WS_THRESHOLD_COLS = ("Usage Threshold", "usageThreshold", "Rejection Threshold")
_WS_DURATION_COLS = ("Blocked Duration", "blockedDuration")
_WS_POLICY_COLS = ("Blocked Duration Policy", "blockedDurationPolicy")
_WS_RULE_ID_COLS = ("Detection Rule Id", "detectionRuleId")
_BLOCK_WS_COLS = ("Workspace Id", "workspaceId")
_BLOCK_POLICY_COLS = ("Expiration Policy Type", "policyType", "Expiration Policy")
_BLOCK_EXPIRE_COLS = ("Expire After Date Time", "expireAfterDateTime")
_MC_WS_COLS = ("Workspace Id", "workspaceId")
_RULE_THRESHOLD_COLS = (
    "Capacity Units Consumption Threshold Percentage",
    "capacityUnitsConsumptionThresholdPercentage",
)
_RULE_DURATION_TYPE_COLS = ("Block Duration Type", "blockDurationType", "type")
_RULE_ID_COLS = ("Actor Auto Detection Rule Id", "id")

_ISO_HOURS_RE = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", re.IGNORECASE)


def _now_utc() -> datetime:
    """Current UTC time truncated to seconds."""
    return datetime.now(timezone.utc).replace(microsecond=0)


def _normalize_col(name: Any) -> str:
    """Column key used for defensive matching (no spaces, underscores, or case)."""
    return re.sub(r"[\s_]+", "", str(name or "")).lower()


def _pick_column(frame: pd.DataFrame, *candidates: str) -> str | None:
    """Find a DataFrame column from candidate titles without assuming one name."""
    if frame is None:
        return None
    lookup = {_normalize_col(col): col for col in frame.columns}
    for candidate in candidates:
        key = _normalize_col(candidate)
        if key in lookup:
            return lookup[key]
    return None


def _is_missing(value: Any) -> bool:
    """True for None, NA, empty string, or the literal 'nan'."""
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    return text == "" or text.lower() in {"nan", "none", "nat", "<na>"}


def _as_text(value: Any) -> str:
    """Stable string for the findings table; empty when the value is missing."""
    if _is_missing(value):
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _as_optional_int(value: Any) -> int | None:
    """Coerce a cell to int, or None when missing / not numeric."""
    if _is_missing(value):
        return None
    if isinstance(value, bool):
        return int(value)
    try:
        number = float(value)
    except (TypeError, ValueError):
        text = str(value).strip().rstrip("%")
        try:
            number = float(text)
        except (TypeError, ValueError):
            return None
    if number != number:  # NaN
        return None
    return int(number)


def _as_optional_float(value: Any) -> float | None:
    """Coerce a cell to float, or None when missing / not numeric."""
    if _is_missing(value):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        text = str(value).strip().rstrip("%")
        try:
            number = float(text)
        except (TypeError, ValueError):
            return None
    if number != number:
        return None
    return number


def _cell(row: pd.Series, frame: pd.DataFrame, *candidates: str) -> Any:
    """Read one cell by candidate column titles."""
    column = _pick_column(frame, *candidates)
    if column is None:
        return None
    return row[column]


def _first_row(frame: pd.DataFrame | None) -> pd.Series | None:
    """First row of a DataFrame, or None when the frame is missing or empty."""
    if frame is None or not isinstance(frame, pd.DataFrame) or frame.empty:
        return None
    return frame.iloc[0]


def _print_columns(label: str, frame: Any) -> None:
    """Print returned columns so operators can inspect the live schema."""
    if isinstance(frame, pd.DataFrame):
        print(f"{label} columns: {list(frame.columns)}")
        print(f"{label} rows: {len(frame)}")
    elif isinstance(frame, dict):
        print(f"{label} returned a dict with keys: {list(frame.keys())}")
    else:
        print(f"{label} returned {type(frame).__name__}")


def _as_dataframe(value: Any) -> pd.DataFrame | None:
    """Accept a DataFrame, a list of records, or a dict payload."""
    if value is None:
        return None
    if isinstance(value, pd.DataFrame):
        return value
    if isinstance(value, list):
        try:
            return pd.DataFrame(value)
        except Exception:
            return None
    if isinstance(value, dict):
        for key in ("value", "rules", "blockedActors", "missionCriticalActors"):
            nested = value.get(key)
            if isinstance(nested, list):
                try:
                    return pd.DataFrame(nested)
                except Exception:
                    return None
        try:
            return pd.DataFrame([value])
        except Exception:
            return None
    return None


def _finding(
    check: str,
    status: str,
    current: Any,
    recommended: Any,
    detail: str,
) -> dict[str, str]:
    """One findings row. status is OK, WARN, or INFO."""
    return {
        "check": check,
        "status": status,
        "current": _as_text(current) if not isinstance(current, str) else current,
        "recommended": (
            _as_text(recommended) if not isinstance(recommended, str) else recommended
        ),
        "detail": detail,
    }


def _parse_block_hours(duration: Any, policy: Any) -> tuple[bool, int | None]:
    """Return (indefinite, hours) from a workspace-rule duration and policy."""
    policy_text = _as_text(policy).lower().replace(" ", "")
    duration_text = _as_text(duration)
    indefinite = policy_text in {"indefinite", "neverexpire", "never"}
    if duration_text.lower() in {"indefinite", "neverexpire", "never"}:
        indefinite = True
    hours = None
    if duration_text:
        iso = _ISO_HOURS_RE.match(duration_text.replace(" ", ""))
        if iso and iso.group(1):
            hours = int(iso.group(1))
        else:
            hours = _as_optional_int(duration_text)
    return indefinite, hours


def _is_indefinite_policy(policy: Any, expire_after: Any) -> bool:
    """True when a blocked actor has no expiry."""
    policy_text = _as_text(policy).lower().replace(" ", "")
    if policy_text in {"neverexpire", "indefinite", "never"}:
        return True
    if policy_text in {"expireafterdate", "expireafter", "hours", "fixeduration", "fixedduration"}:
        return _is_missing(expire_after)
    return _is_missing(expire_after) and policy_text == ""


def _capacity_label(capacity: Any) -> str:
    """Readable capacity argument for planned-call prints."""
    return "None" if capacity is None else repr(capacity)


def _import_surge_protection() -> tuple[Any, str | None]:
    """Import the verified surge_protection functions, or return an error."""
    try:
        from sempy_labs import surge_protection as sp
    except Exception as exc:
        return None, f"Could not import sempy_labs.surge_protection: {exc}"

    required = (
        "get_capacity_surge_protection",
        "get_background_operation_rules",
        "get_workspace_consumption_rules",
        "list_blocked_actors",
        "list_mission_critical_actors",
        "list_actor_auto_detection_rules",
        "set_workspace_consumption_rules",
        "update_capacity_surge_protection",
    )
    missing = [name for name in required if not hasattr(sp, name)]
    if missing:
        return None, (
            "Installed semantic-link-labs is missing: "
            + ", ".join(missing)
            + '. Install with: %pip install -U "semantic-link-labs>=0.19.0"'
        )
    return sp, None


def _safe_call(
    label: str,
    func: Callable[..., Any],
    **kwargs: Any,
) -> tuple[Any, str | None]:
    """Call one surge protection API; return (result, error_message)."""
    try:
        result = func(**kwargs)
        _print_columns(label, result)
        return result, None
    except Exception as exc:
        message = f"{label} failed: {exc}"
        print(message)
        return None, message


def _read_state(sp: Any, capacity: Any) -> dict[str, Any]:
    """Read every surge protection surface; failures become findings later."""
    state: dict[str, Any] = {
        "capacity_df": None,
        "background_df": None,
        "workspace_df": None,
        "blocked_df": None,
        "mission_df": None,
        "rules_df": None,
        "errors": {},
    }

    raw, err = _safe_call(
        "get_capacity_surge_protection",
        sp.get_capacity_surge_protection,
        capacity=capacity,
    )
    state["capacity_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["capacity"] = err

    raw, err = _safe_call(
        "get_background_operation_rules",
        sp.get_background_operation_rules,
        capacity=capacity,
        return_dataframe=True,
    )
    state["background_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["background"] = err

    raw, err = _safe_call(
        "get_workspace_consumption_rules",
        sp.get_workspace_consumption_rules,
        capacity=capacity,
        return_dataframe=True,
    )
    state["workspace_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["workspace"] = err

    raw, err = _safe_call(
        "list_blocked_actors",
        sp.list_blocked_actors,
        capacity=capacity,
    )
    state["blocked_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["blocked"] = err

    raw, err = _safe_call(
        "list_mission_critical_actors",
        sp.list_mission_critical_actors,
        capacity=capacity,
    )
    state["mission_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["mission"] = err

    raw, err = _safe_call(
        "list_actor_auto_detection_rules",
        sp.list_actor_auto_detection_rules,
        capacity=capacity,
    )
    state["rules_df"] = _as_dataframe(raw)
    if err:
        state["errors"]["rules"] = err

    return state


def _workspace_rule_present(frame: pd.DataFrame | None) -> bool:
    """True when a workspace consumption rule has a threshold or rule id."""
    row = _first_row(frame)
    if row is None or frame is None:
        return False
    threshold = _cell(row, frame, *_WS_THRESHOLD_COLS)
    rule_id = _cell(row, frame, *_WS_RULE_ID_COLS)
    policy = _cell(row, frame, *_WS_POLICY_COLS)
    duration = _cell(row, frame, *_WS_DURATION_COLS)
    return not (
        _is_missing(threshold)
        and _is_missing(rule_id)
        and _is_missing(policy)
        and _is_missing(duration)
    )


def _workspace_rule_matches_target(frame: pd.DataFrame | None) -> bool:
    """True when the current workspace rule already matches the target config."""
    if not _workspace_rule_present(frame) or frame is None:
        return False
    row = _first_row(frame)
    if row is None:
        return False
    threshold = _as_optional_float(_cell(row, frame, *_WS_THRESHOLD_COLS))
    indefinite, hours = _parse_block_hours(
        _cell(row, frame, *_WS_DURATION_COLS),
        _cell(row, frame, *_WS_POLICY_COLS),
    )
    if threshold is None or int(threshold) != int(TARGET_REJECTION_THRESHOLD):
        return False
    if bool(TARGET_BLOCK_INDEFINITELY) != bool(indefinite):
        return False
    if not TARGET_BLOCK_INDEFINITELY and hours != int(TARGET_BLOCK_DURATION_HOURS):
        return False
    return True


def validate_state(state: dict[str, Any]) -> list[dict[str, str]]:
    """Validate the collected state against the target configuration."""
    findings: list[dict[str, str]] = []
    errors: dict[str, str] = state.get("errors") or {}

    # --- Capacity-level surge protection ---------------------------------
    if "capacity" in errors:
        findings.append(
            _finding(
                "capacity_surge_protection_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["capacity"]
                + " Capacity admin permission is required. The remaining checks continue.",
            )
        )
    else:
        findings.append(
            _finding(
                "capacity_surge_protection_readable",
                "OK",
                "readable",
                "readable",
                "get_capacity_surge_protection returned a result.",
            )
        )
        frame = state.get("capacity_df")
        row = _first_row(frame)
        if row is None or frame is None:
            findings.append(
                _finding(
                    "capacity_surge_protection_enabled",
                    "WARN",
                    "unknown",
                    "Enabled",
                    "Capacity surge protection state could not be read from the returned columns.",
                )
            )
        else:
            state_value = _as_text(_cell(row, frame, *_CAPACITY_STATE_COLS))
            enabled = state_value.lower() in {"enabled", "on", "true", "1"}
            if enabled:
                findings.append(
                    _finding(
                        "capacity_surge_protection_enabled",
                        "OK",
                        state_value or "Enabled",
                        "Enabled",
                        "Capacity-level surge protection is enabled.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "capacity_surge_protection_enabled",
                        "WARN",
                        state_value or "Disabled",
                        "Enabled",
                        "Capacity-level surge protection is disabled. Background operations "
                        "can run until the capacity reaches the platform rejection limit.",
                    )
                )

            rejection = _as_optional_int(_cell(row, frame, *_CAPACITY_REJECTION_COLS))
            recovery = _as_optional_int(_cell(row, frame, *_CAPACITY_RECOVERY_COLS))
            if rejection is None:
                findings.append(
                    _finding(
                        "capacity_rejection_threshold",
                        "WARN" if enabled else "INFO",
                        "",
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Rejection threshold is empty. Semantic Link Labs leaves threshold "
                        "columns empty when surge protection is disabled.",
                    )
                )
            elif rejection > TARGET_CAPACITY_REJECTION_THRESHOLD:
                findings.append(
                    _finding(
                        "capacity_rejection_threshold",
                        "WARN",
                        rejection,
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Capacity rejection threshold is higher than the target, so "
                        "background rejection starts later than planned.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "capacity_rejection_threshold",
                        "OK",
                        rejection,
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Capacity rejection threshold is at or below the target.",
                    )
                )

            if recovery is None:
                findings.append(
                    _finding(
                        "capacity_recovery_threshold",
                        "INFO",
                        "",
                        str(TARGET_CAPACITY_RECOVERY_THRESHOLD),
                        "Recovery threshold is empty or was not present in the returned columns.",
                    )
                )
            elif rejection is not None and recovery >= rejection:
                findings.append(
                    _finding(
                        "capacity_recovery_threshold",
                        "WARN",
                        recovery,
                        f"< {rejection}",
                        "Recovery threshold must be strictly less than the rejection threshold.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "capacity_recovery_threshold",
                        "OK",
                        recovery,
                        str(TARGET_CAPACITY_RECOVERY_THRESHOLD),
                        "Recovery threshold is present and below the rejection threshold.",
                    )
                )

    # --- Background operation rules --------------------------------------
    if "background" in errors:
        findings.append(
            _finding(
                "background_operation_rules_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["background"],
            )
        )
    else:
        findings.append(
            _finding(
                "background_operation_rules_readable",
                "OK",
                "readable",
                "readable",
                "get_background_operation_rules returned a result.",
            )
        )
        frame = state.get("background_df")
        row = _first_row(frame)
        if row is None or frame is None:
            findings.append(
                _finding(
                    "background_operation_rules_present",
                    "WARN",
                    "none",
                    "configured",
                    "No background operation surge protection rule was returned.",
                )
            )
        else:
            rejection = _as_optional_int(_cell(row, frame, *_BG_REJECTION_COLS))
            recovery = _as_optional_int(_cell(row, frame, *_BG_RECOVERY_COLS))
            if rejection is None:
                findings.append(
                    _finding(
                        "background_rejection_threshold",
                        "WARN",
                        "",
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Background rejection threshold was not found in the returned columns.",
                    )
                )
            elif rejection > TARGET_CAPACITY_REJECTION_THRESHOLD:
                findings.append(
                    _finding(
                        "background_rejection_threshold",
                        "WARN",
                        rejection,
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Background rejection threshold is higher than the target.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "background_rejection_threshold",
                        "OK",
                        rejection,
                        str(TARGET_CAPACITY_REJECTION_THRESHOLD),
                        "Background rejection threshold is at or below the target.",
                    )
                )
            if recovery is None:
                findings.append(
                    _finding(
                        "background_recovery_threshold",
                        "INFO",
                        "",
                        str(TARGET_CAPACITY_RECOVERY_THRESHOLD),
                        "Background recovery threshold was not found in the returned columns.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "background_recovery_threshold",
                        "OK",
                        recovery,
                        str(TARGET_CAPACITY_RECOVERY_THRESHOLD),
                        "Background recovery threshold was read from the rule.",
                    )
                )

    # --- Workspace consumption rules -------------------------------------
    if "workspace" in errors:
        findings.append(
            _finding(
                "workspace_consumption_rules_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["workspace"],
            )
        )
    else:
        findings.append(
            _finding(
                "workspace_consumption_rules_readable",
                "OK",
                "readable",
                "readable",
                "get_workspace_consumption_rules returned a result.",
            )
        )
        frame = state.get("workspace_df")
        if not _workspace_rule_present(frame):
            findings.append(
                _finding(
                    "workspace_consumption_rule_present",
                    "WARN",
                    "none",
                    "configured",
                    "No workspace consumption rule is configured. A single workspace can "
                    "consume the capacity without an automatic block.",
                )
            )
        else:
            findings.append(
                _finding(
                    "workspace_consumption_rule_present",
                    "OK",
                    "configured",
                    "configured",
                    "A workspace consumption rule is present.",
                )
            )
            row = _first_row(frame)
            threshold = (
                _as_optional_float(_cell(row, frame, *_WS_THRESHOLD_COLS))
                if row is not None and frame is not None
                else None
            )
            indefinite, hours = (False, None)
            if row is not None and frame is not None:
                indefinite, hours = _parse_block_hours(
                    _cell(row, frame, *_WS_DURATION_COLS),
                    _cell(row, frame, *_WS_POLICY_COLS),
                )
            if threshold is None:
                findings.append(
                    _finding(
                        "workspace_rejection_threshold",
                        "WARN",
                        "",
                        str(TARGET_REJECTION_THRESHOLD),
                        "Workspace usage threshold was not found in the returned columns.",
                    )
                )
            elif threshold > TARGET_REJECTION_THRESHOLD:
                findings.append(
                    _finding(
                        "workspace_rejection_threshold",
                        "WARN",
                        threshold,
                        str(TARGET_REJECTION_THRESHOLD),
                        "Workspace rejection threshold is higher than the target, so a "
                        "workspace can consume more of the capacity before it is blocked.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "workspace_rejection_threshold",
                        "OK",
                        threshold,
                        str(TARGET_REJECTION_THRESHOLD),
                        "Workspace rejection threshold is at or below the target.",
                    )
                )

            if indefinite and not TARGET_BLOCK_INDEFINITELY:
                findings.append(
                    _finding(
                        "workspace_block_duration",
                        "WARN",
                        "indefinite",
                        f"{TARGET_BLOCK_DURATION_HOURS} hours",
                        "Workspace consumption rule blocks indefinitely. Prefer a finite "
                        "duration unless an admin must review every unblock.",
                    )
                )
            elif (
                not TARGET_BLOCK_INDEFINITELY
                and hours is not None
                and hours != TARGET_BLOCK_DURATION_HOURS
            ):
                findings.append(
                    _finding(
                        "workspace_block_duration",
                        "WARN",
                        f"{hours} hours",
                        f"{TARGET_BLOCK_DURATION_HOURS} hours",
                        "Workspace block duration differs from the target.",
                    )
                )
            elif not TARGET_BLOCK_INDEFINITELY and hours is None and not indefinite:
                findings.append(
                    _finding(
                        "workspace_block_duration",
                        "INFO",
                        _as_text(
                            _cell(row, frame, *_WS_DURATION_COLS)
                            if row is not None and frame is not None
                            else ""
                        ),
                        f"{TARGET_BLOCK_DURATION_HOURS} hours",
                        "Block duration could not be parsed from the returned columns.",
                    )
                )
            else:
                current = (
                    "indefinite"
                    if indefinite
                    else (f"{hours} hours" if hours is not None else "configured")
                )
                recommended = (
                    "indefinite"
                    if TARGET_BLOCK_INDEFINITELY
                    else f"{TARGET_BLOCK_DURATION_HOURS} hours"
                )
                findings.append(
                    _finding(
                        "workspace_block_duration",
                        "OK",
                        current,
                        recommended,
                        "Workspace block duration matches the target policy.",
                    )
                )

    # --- Auto-detection rules (workspace-level GA API) --------------------
    if "rules" in errors:
        findings.append(
            _finding(
                "actor_auto_detection_rules_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["rules"],
            )
        )
    else:
        findings.append(
            _finding(
                "actor_auto_detection_rules_readable",
                "OK",
                "readable",
                "readable",
                "list_actor_auto_detection_rules returned a result.",
            )
        )
        frame = state.get("rules_df")
        if frame is None or frame.empty:
            findings.append(
                _finding(
                    "actor_auto_detection_rule_present",
                    "WARN",
                    "none",
                    "configured",
                    "No actor auto-detection rule is configured. Workspace-level surge "
                    "protection then depends on a manual block or on the older "
                    "workspace consumption rule alone.",
                )
            )
        else:
            findings.append(
                _finding(
                    "actor_auto_detection_rule_present",
                    "OK",
                    str(len(frame)),
                    ">= 1",
                    "At least one actor auto-detection rule is present.",
                )
            )
            high_thresholds: list[str] = []
            indefinite_rules: list[str] = []
            missing_threshold = False
            for _, rule_row in frame.iterrows():
                threshold = _as_optional_int(
                    _cell(rule_row, frame, *_RULE_THRESHOLD_COLS)
                )
                duration_type = _as_text(
                    _cell(rule_row, frame, *_RULE_DURATION_TYPE_COLS)
                )
                rule_id = _as_text(_cell(rule_row, frame, *_RULE_ID_COLS)) or "rule"
                if threshold is None:
                    missing_threshold = True
                elif threshold > TARGET_REJECTION_THRESHOLD:
                    high_thresholds.append(f"{rule_id}={threshold}")
                if duration_type.lower().replace(" ", "") == "indefinite":
                    indefinite_rules.append(rule_id)
            if high_thresholds:
                findings.append(
                    _finding(
                        "actor_auto_detection_threshold",
                        "WARN",
                        ", ".join(high_thresholds),
                        f"<= {TARGET_REJECTION_THRESHOLD}",
                        "One or more auto-detection thresholds are higher than the target.",
                    )
                )
            elif missing_threshold:
                findings.append(
                    _finding(
                        "actor_auto_detection_threshold",
                        "INFO",
                        "unknown",
                        f"<= {TARGET_REJECTION_THRESHOLD}",
                        "Auto-detection threshold was not found in the returned columns.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "actor_auto_detection_threshold",
                        "OK",
                        "within target",
                        f"<= {TARGET_REJECTION_THRESHOLD}",
                        "Auto-detection thresholds are at or below the target.",
                    )
                )
            if indefinite_rules and not TARGET_BLOCK_INDEFINITELY:
                findings.append(
                    _finding(
                        "actor_auto_detection_indefinite_block",
                        "WARN",
                        ", ".join(indefinite_rules),
                        f"{TARGET_BLOCK_DURATION_HOURS} hours",
                        "One or more auto-detection rules block indefinitely.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "actor_auto_detection_indefinite_block",
                        "OK",
                        "none" if not indefinite_rules else ", ".join(indefinite_rules),
                        "finite duration",
                        "Auto-detection rules use a finite block duration, or indefinite "
                        "blocks are allowed by TARGET_BLOCK_INDEFINITELY.",
                    )
                )

    # --- Blocked actors ---------------------------------------------------
    if "blocked" in errors:
        findings.append(
            _finding(
                "blocked_actors_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["blocked"],
            )
        )
    else:
        frame = state.get("blocked_df")
        count = 0 if frame is None else len(frame)
        findings.append(
            _finding(
                "blocked_actors_readable",
                "OK",
                str(count),
                "readable",
                "list_blocked_actors returned a result.",
            )
        )
        if frame is None or frame.empty:
            findings.append(
                _finding(
                    "blocked_workspaces_without_expiry",
                    "OK",
                    "0",
                    "0 without expiry",
                    "No workspaces are currently blocked.",
                )
            )
        else:
            no_expiry: list[str] = []
            for _, blocked_row in frame.iterrows():
                workspace_id = _as_text(_cell(blocked_row, frame, *_BLOCK_WS_COLS))
                policy = _cell(blocked_row, frame, *_BLOCK_POLICY_COLS)
                expire_after = _cell(blocked_row, frame, *_BLOCK_EXPIRE_COLS)
                if _is_indefinite_policy(policy, expire_after):
                    no_expiry.append(workspace_id or "unknown-workspace")
            if no_expiry:
                findings.append(
                    _finding(
                        "blocked_workspaces_without_expiry",
                        "WARN",
                        ", ".join(no_expiry),
                        "expiry set, or a documented indefinite block",
                        "One or more blocked workspaces have no expiry. They stay blocked "
                        "until a capacity admin unblocks them.",
                    )
                )
            else:
                findings.append(
                    _finding(
                        "blocked_workspaces_without_expiry",
                        "OK",
                        "0",
                        "0 without expiry",
                        "Every blocked workspace has an expiry timestamp.",
                    )
                )
            findings.append(
                _finding(
                    "blocked_workspaces_present",
                    "INFO",
                    str(count),
                    "review",
                    "Blocked workspaces reject new operations until they recover or an "
                    "admin unblocks them. Confirm each block is still intended.",
                )
            )

    # --- Mission-critical actors -----------------------------------------
    if "mission" in errors:
        findings.append(
            _finding(
                "mission_critical_actors_readable",
                "WARN",
                "unreadable",
                "readable",
                errors["mission"],
            )
        )
    else:
        frame = state.get("mission_df")
        count = 0 if frame is None else len(frame)
        findings.append(
            _finding(
                "mission_critical_actors_readable",
                "OK",
                str(count),
                "readable",
                "list_mission_critical_actors returned a result.",
            )
        )
        if REQUIRE_MISSION_CRITICAL_WORKSPACE and count == 0:
            findings.append(
                _finding(
                    "mission_critical_workspace_present",
                    "WARN",
                    "0",
                    ">= 1",
                    "No mission-critical workspace is configured. High-priority "
                    "workspaces remain subject to workspace-level surge protection.",
                )
            )
        elif count == 0:
            findings.append(
                _finding(
                    "mission_critical_workspace_present",
                    "INFO",
                    "0",
                    "optional",
                    "No mission-critical workspace is configured.",
                )
            )
        else:
            ids: list[str] = []
            if frame is not None:
                for _, mc_row in frame.iterrows():
                    workspace_id = _as_text(_cell(mc_row, frame, *_MC_WS_COLS))
                    if workspace_id:
                        ids.append(workspace_id)
            findings.append(
                _finding(
                    "mission_critical_workspace_present",
                    "OK",
                    ", ".join(ids) if ids else str(count),
                    ">= 1",
                    "Mission-critical workspaces are exempt from workspace-level surge "
                    "protection. Capacity-level throttling still applies.",
                )
            )

    return findings


def _planned_workspace_call(capacity: Any) -> str:
    """Exact set_workspace_consumption_rules call this script would make."""
    return (
        "set_workspace_consumption_rules("
        f"capacity={_capacity_label(capacity)}, "
        f"rejection_threshold={int(TARGET_REJECTION_THRESHOLD)}, "
        f"block_duration_hours={int(TARGET_BLOCK_DURATION_HOURS)}, "
        f"block_indefinitely={bool(TARGET_BLOCK_INDEFINITELY)})"
    )


def _planned_capacity_call(capacity: Any) -> str:
    """Exact update_capacity_surge_protection call suggested by the audit."""
    return (
        "update_capacity_surge_protection("
        f"capacity={_capacity_label(capacity)}, "
        "enabled=True, "
        f"rejection_threshold={int(TARGET_CAPACITY_REJECTION_THRESHOLD)}, "
        f"recovery_threshold={int(TARGET_CAPACITY_RECOVERY_THRESHOLD)})"
    )


def maybe_apply_workspace_rules(
    sp: Any,
    state: dict[str, Any],
    findings: list[dict[str, str]],
    capacity: Any,
) -> list[dict[str, str]]:
    """Print or apply the workspace consumption rule. Capacity updates stay planned."""
    workspace_call = _planned_workspace_call(capacity)
    capacity_call = _planned_capacity_call(capacity)
    can_write = (not DRY_RUN) and APPLY
    workspace_ok = _workspace_rule_matches_target(state.get("workspace_df"))
    workspace_unreadable = "workspace" in (state.get("errors") or {})

    print("\n=== Planned / applied changes ===")
    print(f"DRY_RUN={DRY_RUN} APPLY={APPLY}")
    print(f"Workspace rule call: {workspace_call}")
    print(
        "Capacity-level call (reported only; this script does not execute it): "
        f"{capacity_call}"
    )
    if not hasattr(sp, "update_capacity_surge_protection"):
        print(
            "update_capacity_surge_protection is not available in this "
            "semantic-link-labs build."
        )

    if workspace_unreadable:
        findings.append(
            _finding(
                "apply_workspace_consumption_rules",
                "INFO",
                "skipped",
                workspace_call,
                "Workspace consumption rules could not be read, so no write was attempted.",
            )
        )
        return findings

    if workspace_ok:
        findings.append(
            _finding(
                "apply_workspace_consumption_rules",
                "OK",
                "already matches target",
                workspace_call,
                "Current workspace consumption rule already matches the target. No write.",
            )
        )
        print("Workspace consumption rule already matches the target. No write.")
        return findings

    if not can_write:
        reason = []
        if DRY_RUN:
            reason.append("DRY_RUN is True")
        if not APPLY:
            reason.append("APPLY is False")
        findings.append(
            _finding(
                "apply_workspace_consumption_rules",
                "INFO",
                "planned",
                workspace_call,
                "Write skipped because "
                + " and ".join(reason)
                + ". Set DRY_RUN=False and APPLY=True to apply.",
            )
        )
        print("Dry-run / read-only: planned call was not executed.")
        print(workspace_call)
        return findings

    try:
        result = sp.set_workspace_consumption_rules(
            capacity=capacity,
            rejection_threshold=int(TARGET_REJECTION_THRESHOLD),
            block_duration_hours=int(TARGET_BLOCK_DURATION_HOURS),
            block_indefinitely=bool(TARGET_BLOCK_INDEFINITELY),
        )
        print("set_workspace_consumption_rules completed.")
        if isinstance(result, dict):
            print(f"set_workspace_consumption_rules keys: {list(result.keys())}")
        findings.append(
            _finding(
                "apply_workspace_consumption_rules",
                "OK",
                "applied",
                workspace_call,
                "Workspace consumption rule was written because DRY_RUN is False "
                "and APPLY is True.",
            )
        )
    except Exception as exc:
        message = f"set_workspace_consumption_rules failed: {exc}"
        print(message)
        findings.append(
            _finding(
                "apply_workspace_consumption_rules",
                "WARN",
                "failed",
                workspace_call,
                message,
            )
        )
    return findings


def findings_frame(rows: list[dict[str, str]]) -> pd.DataFrame:
    """Build the findings DataFrame with a stable column order."""
    if not rows:
        return pd.DataFrame(columns=FINDINGS_COLUMNS)
    frame = pd.DataFrame(rows)
    for column in FINDINGS_COLUMNS:
        if column not in frame.columns:
            frame[column] = ""
    return frame[FINDINGS_COLUMNS]


def print_summary(findings_df: pd.DataFrame) -> None:
    """Print status counts and the findings table."""
    print("\n=== Workspace-level surge protection audit ===")
    if findings_df.empty:
        print("No findings.")
        return
    counts = findings_df["status"].value_counts().to_dict()
    print(
        f"OK: {counts.get('OK', 0)} | "
        f"WARN: {counts.get('WARN', 0)} | "
        f"INFO: {counts.get('INFO', 0)}"
    )
    try:
        display(findings_df)  # noqa: F821  Fabric notebook builtin
    except NameError:
        print(findings_df.to_string(index=False))


def run_audit(capacity: Any = CAPACITY) -> pd.DataFrame:
    """Run the audit and return the findings DataFrame.

    Read calls are wrapped so a missing permission or unsupported endpoint
    becomes a WARN finding. The workspace rule is written only when
    DRY_RUN is False and APPLY is True.
    """
    started = _now_utc()
    print(
        f"Starting workspace surge protection audit at {started.isoformat()} "
        f"(capacity={capacity!r}, DRY_RUN={DRY_RUN}, APPLY={APPLY})."
    )
    print(
        "This script requires capacity admin on the target Fabric capacity. "
        "Default run is read-only."
    )

    if TARGET_REJECTION_THRESHOLD < 1 or TARGET_REJECTION_THRESHOLD > 100:
        raise ValueError("TARGET_REJECTION_THRESHOLD must be between 1 and 100.")
    if not TARGET_BLOCK_INDEFINITELY and TARGET_BLOCK_DURATION_HOURS < 1:
        raise ValueError("TARGET_BLOCK_DURATION_HOURS must be at least 1.")
    if TARGET_CAPACITY_RECOVERY_THRESHOLD >= TARGET_CAPACITY_REJECTION_THRESHOLD:
        raise ValueError(
            "TARGET_CAPACITY_RECOVERY_THRESHOLD must be less than "
            "TARGET_CAPACITY_REJECTION_THRESHOLD."
        )

    sp, import_error = _import_surge_protection()
    if import_error or sp is None:
        findings_df = findings_frame(
            [
                _finding(
                    "semantic_link_labs_available",
                    "WARN",
                    "missing",
                    "semantic-link-labs>=0.19.0",
                    import_error
                    or "sempy_labs.surge_protection could not be imported.",
                )
            ]
        )
        print_summary(findings_df)
        return findings_df

    state = _read_state(sp, capacity)
    findings = validate_state(state)
    findings = maybe_apply_workspace_rules(sp, state, findings, capacity)
    findings_df = findings_frame(findings)
    print_summary(findings_df)
    return findings_df


# Notebook entry point: produce findings_df. Writes stay off unless opted in.
findings_df = run_audit(CAPACITY)

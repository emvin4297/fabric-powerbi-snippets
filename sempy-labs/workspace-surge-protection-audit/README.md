# Workspace-level Surge Protection Audit with Semantic Link Labs

> **Kurzbeschreibung (DE):** Read-only Audit der Kapazitäts- und Workspace-Surge-Protection mit Semantic Link Labs: Regeln, blockierte und mission-kritische Workspaces prüfen. Apply der Workspace-Regel nur opt-in.

![Workspace-level surge protection audit with Semantic Link Labs](./diagram.png)

## Purpose

A busy workspace can consume a large share of a Fabric capacity and leave less compute for everyone else. Capacity-level surge protection rejects new background operations when the capacity approaches a configured threshold. Workspace-level surge protection adds a rolling 24-hour consumption limit per workspace, plus blocked and mission-critical workspace lists.

This snippet is a Fabric notebook script that:

1. Reads the current capacity surge protection state, background operation rules, workspace consumption rules, blocked workspaces, mission-critical workspaces, and actor auto-detection rules.
2. Validates those settings against target thresholds (surge protection disabled, missing workspace rule, threshold too high, indefinite blocks, blocked workspaces with no expiry, no mission-critical workspace).
3. Returns one pandas findings DataFrame with columns `check`, `status` (`OK` / `WARN` / `INFO`), `current`, `recommended`, and `detail`.
4. Writes a workspace consumption rule only when you opt in.

The default run is read-only.

## Prerequisites

- A Microsoft Fabric capacity admin role on the capacity you want to audit. Surge protection APIs require capacity admin access.
- A provisioned Fabric capacity. Surge protection does not apply to F0 capacities.
- Workspace-level surge protection is generally available. Capacity-level surge protection remains the background-operation guardrail.
- A Fabric **Python** notebook in a workspace on that capacity. `CAPACITY = None` resolves to the notebook workspace capacity (or the attached lakehouse capacity, when a lakehouse is attached).
- Semantic Link Labs **0.19.0 or later**. Install it in the first notebook cell:

```python
%pip install -U "semantic-link-labs>=0.19.0"
```

Semantic Link (`sempy`) is already available in Fabric notebooks.

The script uses only these `sempy_labs.surge_protection` functions:

- `get_capacity_surge_protection(capacity=None)`
- `get_background_operation_rules(capacity=None, return_dataframe=True)`
- `get_workspace_consumption_rules(capacity=None, return_dataframe=True)`
- `list_blocked_actors(capacity=None)`
- `list_mission_critical_actors(capacity=None)`
- `list_actor_auto_detection_rules(capacity=None)`
- `set_workspace_consumption_rules(capacity=None, rejection_threshold=75, block_duration_hours=24, block_indefinitely=False)`
- `update_capacity_surge_protection(capacity=None, enabled=None, rejection_threshold=None, recovery_threshold=None)`

Each read is wrapped so a missing permission or an unsupported endpoint becomes a `WARN` finding instead of stopping the notebook. Returned DataFrame columns are printed (`df.columns`) and matched defensively.

## Parameters

Set these at the top of `workspace_surge_protection_audit.py` before a run:

| Parameter | Default | Meaning |
| --- | --- | --- |
| `CAPACITY` | `None` | Capacity name or ID. `None` uses the notebook workspace capacity. |
| `DRY_RUN` | `True` | Keep `True` until the findings have been reviewed. |
| `APPLY` | `False` | Opt-in write flag. A write also requires `DRY_RUN = False`. |
| `TARGET_REJECTION_THRESHOLD` | `75` | Workspace CU consumption threshold, as a percent of capacity (1–100). A current value **above** this target is `WARN`. |
| `TARGET_BLOCK_DURATION_HOURS` | `24` | Finite block duration for the workspace consumption rule. |
| `TARGET_BLOCK_INDEFINITELY` | `False` | When `False`, an indefinite workspace or auto-detection block is `WARN`. |
| `TARGET_CAPACITY_REJECTION_THRESHOLD` | `75` | Capacity / background rejection threshold used for comparison. |
| `TARGET_CAPACITY_RECOVERY_THRESHOLD` | `25` | Capacity recovery threshold used for comparison. Must be below the rejection threshold. |
| `REQUIRE_MISSION_CRITICAL_WORKSPACE` | `True` | When `True`, an empty mission-critical list is `WARN`. |

## Safety

- **Read-only default.** `DRY_RUN = True` and `APPLY = False`. The script prints the planned `set_workspace_consumption_rules(...)` call and does not change the capacity.
- **Opt-in write.** The workspace consumption rule is written only when `DRY_RUN` is `False` **and** `APPLY` is `True`, and only when the current rule does not already match the target.
- **Capacity-level changes stay planned.** If capacity surge protection is disabled or the thresholds differ, the script reports the finding and prints the planned `update_capacity_surge_protection(...)` call. It does not execute that call.
- **No block, unblock, or mission-critical mutations.** The script lists blocked and mission-critical workspaces. It does not create or delete those records.
- Review `WARN` rows before any apply. An indefinite block, a missing expiry, or a high threshold can interrupt production workspaces.

## Usage

1. Create a Fabric Python notebook in a workspace on the capacity you want to audit.
2. In the first cell run `%pip install -U "semantic-link-labs>=0.19.0"`, then restart the kernel if prompted.
3. Paste or import `workspace_surge_protection_audit.py`.
4. Leave `CAPACITY = None` to audit the notebook workspace capacity, or set a capacity name or ID.
5. Keep `DRY_RUN = True` and `APPLY = False` for the first run.
6. Run the notebook. Review `findings_df` and the printed column lists from each API call.
7. To apply the target workspace consumption rule, set `DRY_RUN = False` and `APPLY = True`, then run again. Confirm the planned call first.

A scheduled notebook can keep the read-only defaults and persist or email `findings_df` from a later cell. Keep writes out of the schedule unless a capacity admin has approved the target rule.

## Sample output shape

`findings_df` is one pandas DataFrame. Example rows:

| check | status | current | recommended | detail |
| --- | --- | --- | --- | --- |
| `capacity_surge_protection_enabled` | `WARN` | `Disabled` | `Enabled` | Capacity-level surge protection is disabled. |
| `workspace_consumption_rule_present` | `WARN` | `none` | `configured` | No workspace consumption rule is configured. |
| `workspace_rejection_threshold` | `WARN` | `90` | `75` | Workspace rejection threshold is higher than the target. |
| `workspace_block_duration` | `WARN` | `indefinite` | `24 hours` | Workspace consumption rule blocks indefinitely. |
| `blocked_workspaces_without_expiry` | `WARN` | `<workspace-id>` | `expiry set, or a documented indefinite block` | A blocked workspace has no expiry. |
| `mission_critical_workspace_present` | `WARN` | `0` | `>= 1` | No mission-critical workspace is configured. |
| `apply_workspace_consumption_rules` | `INFO` | `planned` | `set_workspace_consumption_rules(...)` | Write skipped because `DRY_RUN` is True and `APPLY` is False. |

Status values are `OK`, `WARN`, and `INFO`. The printed summary counts those statuses.

## Diagram

The diagram at the top of this README (`diagram.png`) shows the three audit steps: capacity state, workspace actors and rules, and validation with write-on-opt-in.

## License

This snippet is part of [fabric-powerbi-snippets](../../) and is licensed under the [MIT License](../../LICENSE).

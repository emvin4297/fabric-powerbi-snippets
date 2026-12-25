# Fabric Policies (Preview): Capacity-scoped ItemCreation PolicySet Validator & Automation Template

> **Kurzbeschreibung (DE):** Validiert und erzeugt kapazitätsbezogene ItemCreation-PolicySets (Preview) mit GUID- und API-Item-Typ-Prüfung, automatischem 50-ID-Batching und Dry-Run. Schreiben nur opt-in; die Aktivierung bleibt ein separater Schritt für Kapazitätsadmins.

![Fabric Policies (Preview) ItemCreation validator](./diagram.png)

## Purpose

Fabric Policies (Preview) can restrict who creates which item types on a capacity. An `ItemCreation` PolicySet is capacity-scoped. After Advanced allow rules are active, every unmatched item creation is implicitly blocked. The REST API also enforces hard limits: 1–50 values per condition, at most 50 rules per policy type, UUID identifiers instead of display names, and API item-type identifiers such as `DataPipeline` instead of the portal label `Pipeline`.

This snippet is a Fabric notebook script that:

1. Validates `ItemCreation` rule specs against the PolicySet Beta definition schema (`policySet.json`).
2. Rejects empty `workspace_ids`, omitted workspace lists (unless you opt in to a capacity-wide rule), invalid UUIDs, UI display names, and unsupported operators.
3. Splits AnyOf lists longer than 50 values into deterministic batched rules, using the Cartesian product when more than one dimension exceeds the limit.
4. Builds a Beta definition (`format: Beta`, part path `policySet.json`, `payloadType: InlineBase64`) with capacity scope.
5. Optionally lists live PolicySets, reads the target definition, and produces a rule-level diff (`added`, `modified`, `unchanged`, `removed`).
6. Creates or updates the PolicySet only when you opt in. The script never activates a PolicySet.

The default run is read-only and works offline. Live calls that fail with 403, 404, or Preview-not-enabled become status rows so the notebook still completes in a showcase workspace.

## Prerequisites

- A Microsoft Fabric workspace on a supported capacity. Policy set items are Preview.
- The **Policies (preview)** tenant setting enabled for the identities that create PolicySets.
- A Fabric **Python** notebook. Semantic Link (`sempy`) is already available in Fabric notebooks and supplies `FabricRestClient` plus `get_workspace_id()`.
- Viewer permission to list PolicySets. Read/write permission on the PolicySet item to get or update its definition. Contributor permission to create a PolicySet.
- Capacity admin permission only for the later activation step. This script does not activate PolicySets.
- For a local offline run: Python 3 with `pandas`. Live local calls also need `requests` and a `FABRIC_TOKEN` environment variable.

Store PolicySets in a secured administrative workspace. The workspace that stores a PolicySet is not the enforcement scope. Scope is set at creation and cannot be changed later.

## Parameters

Set these at the top of `fabric_policies_item_creation_validator.py` before a run:

| Parameter | Default | Meaning |
| --- | --- | --- |
| `WORKSPACE_ID` | `None` | Workspace that stores the PolicySet. `None` resolves the current Fabric workspace. |
| `POLICY_SET_NAME` | `"capacity-item-creation-policy"` | Display name of the target PolicySet. |
| `LIVE_AUDIT` | `True` | List live PolicySets and read the target definition when a client is available. |
| `DRY_RUN` | `True` | Keep `True` until the generated definition and diff have been reviewed. |
| `APPLY` | `False` | Opt-in write flag. A write also requires `DRY_RUN = False`. |
| `ALLOW_CAPACITY_WIDE_RULE` | `False` | When `False`, omitted `workspace_ids` is an error. Omitting `workspace.id` applies the rule to every workspace on the capacity. |
| `ALLOW_RULE_REMOVAL` | `False` | When `False`, `updateDefinition` is refused if the diff contains `removed` rules. |
| `INCLUDE_BATCHING_EXAMPLE` | `False` | When `True`, appends a helper spec with 51 workspace IDs so you can inspect batching. |
| `RULE_SPECS` | one example rule | Rule specs with placeholder UUIDs. Replace them before apply. |

Each rule spec uses:

- `displayName` (required), optional `description`
- `group_ids`: Entra security group object IDs (`principal.groups.id`)
- `item_types`: Fabric API item-type identifiers (`item.type`)
- `workspace_ids`: Fabric workspace UUIDs (`workspace.id`)
- `group_operator`, `item_type_operator`, `workspace_operator`: `AnyOf` or `NoneOf`

Omit a dimension when it should not restrict the rule. Do not pass an empty list.

## Safety

- **Read-only default.** `DRY_RUN = True` and `APPLY = False`. The script prints the generated `policySet.json` and does not create or update a PolicySet.
- **Opt-in write.** Create or `updateDefinition` runs only when `DRY_RUN` is `False` **and** `APPLY` is `True`, and only after validation succeeds.
- **Non-empty workspace guard.** `workspace_ids = []` is rejected. Omitted `workspace_ids` is rejected unless `ALLOW_CAPACITY_WIDE_RULE = True`, because omitting `workspace.id` applies the rule to every workspace on the capacity.
- **Implicit block.** Advanced `ItemCreation` `Allow` rules switch enforcement from allow-all to allow-list. Review unmatched item types, groups, and workspaces before activation.
- **Full definition replacement.** `POST .../updateDefinition` replaces the entire `policySet.json`. Any omitted existing rule is deleted. The script diffs generated rules against live rules and refuses the update when `removed` is non-empty unless `ALLOW_RULE_REMOVAL = True`. Non-`ItemCreation` live rules are copied forward so they are not dropped by accident.
- **No automatic activation.** Creating or updating a PolicySet leaves it inactive. A capacity admin must activate it as a separate explicit step. Git integration does not activate PolicySets. Policy changes can take up to 15 minutes to apply after activation.
- **50-value and 50-rule limits.** AnyOf lists longer than 50 values are batched. NoneOf lists longer than 50 values are rejected, because splitting NoneOf across OR-combined rules would change evaluation semantics. The batched result must stay within 50 `ItemCreation` rules.

## Usage

1. Create a Fabric Python notebook in the workspace that stores PolicySets.
2. Paste or import `fabric_policies_item_creation_validator.py`.
3. Replace the placeholder group and workspace UUIDs in `RULE_SPECS`. Use API item-type identifiers (`DataPipeline`, `SemanticModel`), not portal labels (`Pipeline`, `Dataset`).
4. Keep `DRY_RUN = True` and `APPLY = False` for the first run.
5. Run the notebook. Review `validation_df`, `rules_df`, `audit_df`, `policy_sets_df`, and `diff_df`.
6. To inspect batching, call `example_rule_spec_with_many_workspaces(51)` or set `INCLUDE_BATCHING_EXAMPLE = True`.
7. To create or update the PolicySet, set `DRY_RUN = False` and `APPLY = True`, then run again. Confirm the planned action first.
8. Activate the PolicySet separately in the Policies center or with the capacity activation API after a capacity admin review.

Local offline validation:

```bash
python fabric_policies_item_creation_validator.py
```

`LIVE_AUDIT = True` still runs. Without Semantic Link or `FABRIC_TOKEN`, the live audit records a status row and the offline validation still completes.

A scheduled notebook can keep the read-only defaults and persist `validation_df` or `diff_df` from a later cell. Keep writes out of the schedule unless a capacity admin has approved the target definition.

## REST API and definition

The script uses the Fabric Policies (Preview) REST APIs:

| Operation | Call |
| --- | --- |
| List | `GET https://api.fabric.microsoft.com/v1/workspaces/{workspaceId}/policySets` (follows `continuationToken`) |
| Get definition | `POST .../policySets/{policySetId}/getDefinition?format=Beta` (LRO) |
| Create | `POST .../policySets` (LRO, opt-in) |
| Update definition | `POST .../policySets/{policySetId}/updateDefinition` (LRO, opt-in) |

`ItemCreation` requires `"properties": {"scope": {"type": "Capacity"}}`. The REST API rejects Workspace scope for this policy type.

Supported `targetProperty` paths:

- `principal.groups.id` — 1–50 Entra security group object IDs
- `item.type` — 1–50 Fabric API item-type identifiers
- `workspace.id` — 1–50 Fabric workspace UUIDs (`workspace.name` is rejected with `UnsupportedPropertyValue`)

Conditions in a rule use AND. Separate rules use OR. Values in a predicate use OR for `AnyOf`.

## Sample output shape

`validation_df` is one pandas DataFrame. Example rows:

| check | status | current | recommended | detail |
| --- | --- | --- | --- | --- |
| `implicit_block_allow_list` | `WARN` | `Allow rules` | `review unmatched item creation` | Advanced ItemCreation Allow rules switch enforcement from allow-all to allow-list. |
| `rule[1]_item_types` | `OK` | `Notebook, DataPipeline, Lakehouse` | `API item-type identifiers` | Item types use Fabric API identifiers. |
| `item_creation_rule_limit` | `OK` | `1` | `<= 50` | Batched ItemCreation rule count is within the platform limit. |
| `apply_policy_set` | `INFO` | `planned` | `createPolicySet` | Write skipped because `DRY_RUN` is True and `APPLY` is False. |

`audit_df` records live-call outcomes, including empty lists and 403/404/Preview-not-enabled responses. Status values are `OK`, `WARN`, `ERROR`, and `INFO`.

## Diagram

The diagram at the top of this README (`diagram.png`) shows the three steps: validate guardrails, batch and build `policySet.json`, then diff and apply with dry-run defaults.

## License

This snippet is part of [fabric-powerbi-snippets](../../) and is licensed under the [MIT License](../../LICENSE).

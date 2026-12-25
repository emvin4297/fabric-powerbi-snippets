# fabric-powerbi-snippets

Practical, runnable snippets for Microsoft Fabric and Power BI. Each snippet is a small, self-contained pattern you can copy into a notebook, pipeline, semantic model, or SQL session.

> **Hinweis (DE):** Diese Sammlung enthält praxisnahe, unabhängig ausführbare Snippets für Microsoft Fabric und Power BI – nach Kategorie geordnet und zur direkten Übernahme in Notebooks, Pipelines und semantische Modelle gedacht.

All code and comments are in English. Snippet READMEs start with a short German description for indexing.

## Categories

| Folder | Contents |
| --- | --- |
| [`pyspark-fabric/`](pyspark-fabric/) | PySpark notebooks and jobs for Fabric Lakehouses (Delta maintenance, ingestion, quality). |
| [`sempy-labs/`](sempy-labs/) | Semantic Link / SemPy Labs automation for workspaces, models, and refresh. |
| [`dax/`](dax/) | Reusable DAX measure and calculation patterns. |
| [`power-query/`](power-query/) | Power Query M snippets for semantic models and dataflows. |
| [`azure-sql-synapse/`](azure-sql-synapse/) | T-SQL patterns for Azure SQL and dedicated/serverless Synapse pools. |

Empty category folders are placeholders; snippets will be added over time.

## Snippet index

| Date | Category | Title | Summary |
| --- | --- | --- | --- |
| 2026-12-02 | [pyspark-fabric](pyspark-fabric/delta-table-maintenance-optimize-vorder-vacuum/) | [Automated Delta Table Maintenance (OPTIMIZE, V-Order & VACUUM)](pyspark-fabric/delta-table-maintenance-optimize-vorder-vacuum/) | Production-safe PySpark maintenance for Fabric Lakehouse Delta tables: discovery, OPTIMIZE with V-Order, 168-hour VACUUM, informative dry-run, and metrics. |
| 2026-12-04 | [sempy-labs](sempy-labs/direct-lake-fallback-framing-check/) | [Direct Lake Fallback & Framing Check with Semantic Link Labs](sempy-labs/direct-lake-fallback-framing-check/) | Read-only health check for Direct Lake models: fallback risk, SKU guardrail utilisation, and stale framing vs. the latest Delta commit. |
| 2026-12-08 | [sempy-labs](sempy-labs/vertipaq-multi-model-memory-analysis/) | [VertiPaq Memory Analysis Across Multiple Semantic Models with Semantic Link Labs](sempy-labs/vertipaq-multi-model-memory-analysis/) | Read-only VertiPaq memory analysis across all semantic models in one or more workspaces: consolidated sizes, cardinality, and rule-based savings hints. Direct Lake sizes follow current residency. |
| 2026-12-11 | [dax](dax/dynamic-time-intelligence-calculation-groups/) | [Dynamic Time Intelligence with Calculation Groups](dax/dynamic-time-intelligence-calculation-groups/) | Calculation-group pattern for YTD, MTD, QTD, PY, YoY, and YoY % without measure explosion, including dynamic format strings and a dry-run Fabric notebook. |
| 2026-12-15 | [power-query](power-query/query-folding-diagnostics/) | [Query Folding Diagnostics & Folding-Friendly Transformations in Power Query](power-query/query-folding-diagnostics/) | Diagnose whether Power Query steps still fold against Azure SQL (Value.Metadata, Value.NativeQuery with EnableFolding, Table.View tracing), and keep filter, columns, and group by before folding traps. |
| 2026-12-18 | [power-query](power-query/dynamic-date-table-german-holidays-iso-week/) | [Dynamic Date Table in Power Query (Fiscal Year, Working Days, German Public Holidays & ISO Week)](power-query/dynamic-date-table-german-holidays-iso-week/) | Pure M date table with configurable fiscal year, German public holidays for all 16 federal states (Easter algorithm, duplicate-safe join), working-day flags, ISO-8601 weeks, and relative offsets. |
| 2026-12-22 | [sempy-labs](sempy-labs/workspace-surge-protection-audit/) | [Workspace-level Surge Protection Audit with Semantic Link Labs](sempy-labs/workspace-surge-protection-audit/) | Read-only audit and validation of capacity and workspace surge protection rules, blocked and mission-critical workspaces, with opt-in apply of the workspace consumption rule. |
| 2026-12-25 | [pyspark-fabric](pyspark-fabric/fabric-policies-item-creation-validator/) | [Fabric Policies (Preview): Capacity-scoped ItemCreation PolicySet Validator & Automation Template](pyspark-fabric/fabric-policies-item-creation-validator/) | Validate, batch, and dry-run capacity-scoped ItemCreation PolicySets: GUID and API item-type checks, 50-ID batching, live rule diff, and opt-in create/update without automatic activation. |

The machine-readable catalog is [`manifest.json`](manifest.json).

## Using a snippet

1. Open the snippet folder and read its `README.md`.
2. Copy the script or query into a Fabric notebook, pipeline, model, SQL session, or Power Query Advanced Editor as documented there.
3. Keep the snippet's safe defaults (for example dry-run and 168-hour VACUUM retention) until you have reviewed the plan against your Lakehouse.

## License

This repository is licensed under the [MIT License](LICENSE).

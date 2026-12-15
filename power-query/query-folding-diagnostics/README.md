# Query Folding Diagnostics & Folding-Friendly Transformations in Power Query

> **Kurzbeschreibung (DE):** Diagnose, ob Power-Query-Schritte gegen Azure SQL / SQL Server noch folden (`Value.Metadata`, `Value.NativeQuery` mit `EnableFolding`, `Table.View`-Trace) – und eine folding-freundliche Schrittfolge (Filter, Spalten, Group By zuerst) im Vergleich zu typischen Folding-Fallen.

![Query folding diagnostics: keep work at Azure SQL, find the step where folding breaks](./diagram.png)

## Problem

Query folding is the translation of Power Query M into a native source query (T-SQL on Azure SQL Database). While folding holds, filters, column pruning, and aggregations run at the database. The first step the connector cannot translate runs in the mashup engine, and **every step after it is local too** — even if those later steps would have folded on their own.

That break is easy to introduce and hard to see. `Table.AddIndexColumn`, an early `Table.Buffer`, a merge across sources or privacy levels, or a text transform with no SQL equivalent (Microsoft documents **Capitalize Each Word** / `Text.Proper` as never folding) can pull a large `SalesLT.SalesOrderHeader` into the engine before the filter you meant to push down.

Power Query M does **not** document a boolean `IsFolded` (or similar) on `Value.Metadata`. Metadata keys differ by connector; `Sql.Database` often returns an empty record `[]`. Treating a missing field as “does not fold” is wrong.

## Best-Practice Solution

Keep **foldable work first** (filter rows, remove unused columns, group / join tables from the same SQL database) and put **folding-breaking work last** (index columns, buffers, `Text.Proper`, cross-source merges).

This snippet provides:

1. **`fnFoldingCheck.pq`** — a blank-query function. For a table step it lists `Value.Metadata(step)` and `Value.Metadata(Value.Type(step))` **as they actually are** (field names and a safe rendering). It does not invent metadata keys. Use it together with the editor: folding indicators (Power Query Online), **View Native Query**, and the **query plan**.
2. **`fnFoldingTraceView.pq`** — wraps a table in `Table.View` with the documented handlers (`GetType`, `GetRows`, `GetRowCount`, `OnTake`, `OnSkip`, `OnSelectColumns`, `OnSelectRows`, `OnSort`). When the engine offers a foldable operation to the view, the handler runs, `Diagnostics.Trace` records it if tracing is on, and `Value.Metadata(result)[FoldingTrace]` lists the events (except `Table.RowCount`, which is only traced). In Dataflow Gen2 the `FoldingTrace` metadata may be `null`; see Limitations. This is the same extension point custom connectors use (Microsoft Learn, TripPin “Basic Query Folding”). It is **not** a substitute for View Native Query on the original SQL query.
3. **`folding-friendly.pq`** — Azure SQL (`Sql.Database`) against AdventureWorksLT-style `SalesLT.SalesOrderHeader`: `Table.SelectRows` → `Table.SelectColumns` → `Table.Group`.
4. **`folding-breaks.pq`** — the same source with an early index, `Table.Buffer`, `Text.Proper`, and a merge to a local `#table` (mashup engine / privacy boundary).
5. **`folding-fixed.pq`** — filter and prune first, left-join `SalesLT.Customer` **on the same** `Sql.Database` (can fold as SQL `JOIN`, depending on the connector and source), group, then add the index last.
6. **`native-query-enable-folding.pq`** — `Value.NativeQuery(Source, sql, null, [EnableFolding = true])` on the database navigation table so later M steps can still fold. `Sql.Database(..., [Query = "…"])` does **not** keep folding for subsequent steps.

Server and database are placeholders (`<your-server>.database.windows.net`, `<your-db>`). Tables are the public AdventureWorksLT sample (`SalesLT`), not customer data.

## How it works

### What folding is

The mashup engine asks the connector whether it can implement a transformation as native SQL. `Sql.Database` (SQL Server and Azure SQL) typically folds `Table.SelectRows` (WHERE), `Table.SelectColumns` (column list), `Table.Sort` (ORDER BY), `Table.FirstN` (TOP / OFFSET FETCH), `Table.Group` with `Table.RowCount` / `List.Sum` / `List.Min` / `List.Max` / `List.Average` (GROUP BY), and joins between tables from **the same** database (whether a same-source join folds depends on the connector and the source). File sources have no query engine and do not fold.

Folding is **per connector and per predicate**. A simple `[Status] = 5` usually folds; a predicate that calls a custom function, `Text.Proper`, or another query often does not.

### Diagnosing a step (editor)

These editor tools are the ground truth. They are connector-dependent.

| Tool | Where | What it shows |
| --- | --- | --- |
| Query folding indicators | Applied steps, Power Query Online / Dataflows | Whether the query **up to that step** folds. Source/navigation on SQL can be inconclusive; folding often starts at the table. A later green step can mean an unused non-folding transform was optimized away. |
| View Native Query (in Fabric also labelled "View data source query") | Right-click a step (SQL Server / Azure SQL and other relational connectors) | The T-SQL sent if the step still folds. Greyed out means that step is not fully folded. |
| Query plan | Power Query Online / Dataflows | Remote (source) vs mashup-engine operators. |

Indicators are **not** sequential in the way a step-by-step traffic light suggests: “not folding” means *something* up to that step is local, not that *nothing* folded. Compare with the last folding step.

Indicators can also be **too optimistic**. In a test with Dataflow Gen2 against a Fabric Lakehouse SQL analytics endpoint, the same-source join in `folding-fixed.pq` showed a folding indicator up to **Grouped rows**, but the native query at **Merged customer** contained no `JOIN`, and **View data source query** was disabled at **Expanded customer** and **Grouped rows**. The join most likely did not fold. Always verify with **View Native Query** / **View data source query** or the **query plan**, and check that the generated SQL really contains the expected `JOIN`, `WHERE`, or `GROUP BY`.

### `Value.Metadata` (`fnFoldingCheck`)

`Value.Metadata(value)` returns the metadata record M attaches to a value (`meta` operator). Connectors **may** put extra fields there; they are **not** a documented folding schema. This function prints `Record.FieldNames` and a type-safe rendering of values. Empty metadata on `Sql.Database` is normal.

Do not look for undocumented names such as `IsFolded`, `QueryFolding`, or `NativeQuery` on that record.

### `Table.View` (`fnFoldingTraceView`)

`Table.View(table, handlers)` lets a view intercept operations. Implemented handlers in this snippet match Microsoft Learn (TripPin):

| Handler | M operation (typical) |
| --- | --- |
| `GetType` / `GetRows` | Schema and row materialisation |
| `GetRowCount` | `Table.RowCount` |
| `OnTake` | `Table.FirstN` / preview top-N |
| `OnSkip` | `Table.Skip` |
| `OnSelectColumns` | `Table.SelectColumns` |
| `OnSelectRows` | `Table.SelectRows` |
| `OnSort` | `Table.Sort` (`[Name = …, Order = Order.Ascending \| Order.Descending]`) |

If a handler is missing or raises an error, the engine applies the default behaviour to the inner table. There is **no** `OnAddIndexColumn` handler; `Table.AddIndexColumn` always falls through.

The wrapper **re-applies** handled operations to the inner table so a `Sql.Database` source can still fold underneath. Folding indicators on the wrapper can still differ from the unwrapped query. Read `Value.Metadata(…)[FoldingTrace]` — that field is attached by this function with `meta`, not by the SQL connector.

Limitation: in Dataflow Gen2, `Value.Metadata(…)[FoldingTrace]` may be `null`, because the engine does not propagate the meta record. In a Fabric test the function returned a table without errors and the `Diagnostics.Trace` output worked, but `FoldingTrace` was always `null`. `Table.RowCount` calls `GetRowCount`, which is only written to the `Diagnostics.Trace` output and is not logged in `FoldingTrace`.

`OnGroup`, `OnJoin`, and `OnAddColumn` are omitted: their exact signatures are used in custom-connector samples and are easy to get wrong; unhandled operations use the default path.

### `Value.NativeQuery` and `EnableFolding`

`Value.NativeQuery(target, query, parameters, options)` runs source-specific SQL. For SQL Server / Azure SQL, `target` is the **database** navigation table from `Sql.Database` (the `Source` step), not a child table.

`[EnableFolding = true]` is required if later M steps should fold as a subquery. Microsoft lists this option for Amazon Redshift, Dataverse (enhanced compute), Google BigQuery, PostgreSQL, SAP HANA, Snowflake, and SQL Server. Other connectors may reject or ignore it.

`Sql.Database(server, database, [Query = "SELECT …"])` executes native SQL but **does not** keep folding for steps after it.

## Typical folding traps

| Trap | Why it breaks | Folding-friendly alternative |
| --- | --- | --- |
| `Table.AddIndexColumn` early | No T-SQL the SQL connector emits; rows are numbered in the mashup engine, so later steps cannot fold | Filter, prune, join, and group first; add the index **last** (see `folding-fixed.pq`) |
| `Table.Buffer` early | Officially isolates the table in memory and **prevents downstream folding** | Do not buffer unless you need a stable in-memory snapshot. To stop folding without buffering, use `Table.StopFolding` at the **last** step that must be local |
| `Table.StopFolding` | Intentionally blocks downstream source queries (official) | Use only when you must detach from the source; never as a default on the raw table |
| Merge across sources / privacy levels | A join to a local `#table`, Excel, or another database cannot be one SQL statement. The data-privacy firewall may buffer when privacy levels differ | Join tables from the **same** `Sql.Database` (can fold as SQL `JOIN`, depending on the connector and source; verify in the native query). Keep cross-source merges last, after the SQL side is reduced |
| `Text.Proper` / Capitalize Each Word | Microsoft documents this transform as **never folding** (no SQL equivalent the connector emits) | Keep foldable filters and groups first; apply `Text.Proper` last, or compute a display column in SQL if it must run at the source |
| Other M with no SQL equivalent | Custom functions, some text/list helpers, `Table.FillDown`, fuzzy merge, and similar stay in the mashup engine | Rewrite with `Table.SelectRows` / `SelectColumns` / `Group` / same-source join, or a native query with `EnableFolding = true` |
| `Sql.Database(..., [Query = "…"])` | Native SQL via the `Query` option does not fold subsequent M | `Value.NativeQuery(Source, sql, null, [EnableFolding = true])` on supported connectors |
| Filter / group **after** a breaking step | Folding does not resume for later steps that depend on the local result (unless the engine can prove the breaking transform is unused) | Reorder: reduce at the source, then break |

`Text.Contains`, `Text.StartsWith`, and `Text.EndsWith` **often do fold** on SQL (typically `LIKE` / `CHARINDEX`). They are not the trap; `Text.Proper` is.

## Prerequisites

- Power BI Desktop, a Fabric **Dataflow Gen2**, or Power Query Online, with permission to run M in the Advanced Editor.
- An Azure SQL Database (or SQL Server) you can read. The examples use AdventureWorksLT-style names: `SalesLT.SalesOrderHeader` and `SalesLT.Customer`. Replace server, database, schema, and table if your sample differs. `OrderDate` in AdventureWorksLT is typically 2008; change the date filter if needed.
- Credentials for `Sql.Database`. The first `Value.NativeQuery` step asks you to confirm native SQL.
- The snippet queries start from the `Sql.Database` navigation table (`Source`) and navigate to the table themselves. If Power Query creates the source query automatically and adds a navigation step to a specific table, remove that navigation step so that the query returns the database navigation table. Otherwise the snippet's own navigation fails with `Expression.Error: The key didn't match any rows in the table.`
- Folding indicators and the query plan: Power Query Online / Dataflows. **View Native Query**: Power BI Desktop and Online when the connector supports it (SQL Server / Azure SQL does).

## Usage

1. Copy `fnFoldingCheck.pq` into a blank query named `fnFoldingCheck`. Copy `fnFoldingTraceView.pq` into a blank query named `fnFoldingTraceView`.
2. Copy `folding-friendly.pq` into a new query. Set `Server` and `Database`. Apply. Right-click **Grouped rows** → **View Native Query** (or check the folding indicator). You should see `WHERE`, a column list, and `GROUP BY` in T-SQL.
3. Copy `folding-breaks.pq`. View Native Query on **Added index** or **Buffered early** is expected to be unavailable. Compare duration and the SQL sent (Query Diagnostics) with the friendly query.
4. Copy `folding-fixed.pq`. Check with **View Native Query** / **View data source query** or the query plan whether the join and group fold; do not rely on the folding indicator alone, and check that the native SQL contains the `JOIN`. The index is last and local.
5. Optional: copy `native-query-enable-folding.pq`. Confirm native queries, then check that the subsequent steps (select columns and group) still fold and that View Native Query wraps your SQL in a subquery.
6. On any table step `Step`:
   - `fnFoldingCheck(Step, "Step")` — metadata dump (often empty on SQL).
   - `Traced = fnFoldingTraceView(Step)` then `Table.SelectRows(Traced, each [Status] = 5)` then `Value.Metadata(…)[FoldingTrace]` — handler log for **subsequent** operations. If this is `null` (observed in Dataflow Gen2), use the `Diagnostics.Trace` output instead.

In Power BI Desktop, enable **Tools → Query Diagnostics** (or the equivalent Diagnostics view) if you want `Diagnostics.Trace` lines from `fnFoldingTraceView` in the diagnostic output. Tracing off does not change the table result.

### Diagnose one step (example)

```powerquery
let
    // Requires queries named fnFoldingCheck and Folding friendly (or inline those steps).
    Diagnostic = fnFoldingCheck(#"Folding friendly", "Grouped rows")
in
    Diagnostic
```

## Limitations

- There is **no** documented M function that returns whether an arbitrary `Sql.Database` step folded. `fnFoldingCheck` only reports real `Value.Metadata` keys. Empty metadata is not a folding verdict.
- `fnFoldingTraceView` intercepts the inner table. It shows whether the engine offered later operations to `Table.View` handlers. Confirm the original SQL query with View Native Query or the query plan.
- The `FoldingTrace` meta record of `fnFoldingTraceView` may be `null` in Dataflow Gen2, because metadata is not propagated there. The `Diagnostics.Trace` output works.
- Folding indicators can be misleading. A same-source join can fold depending on the connector and source; in a Fabric Lakehouse SQL analytics endpoint test, the join was not part of the native query.
- `OnGroup` / `OnJoin` / `OnAddColumn` are not implemented in the tracer. `Table.Group` and `Table.NestedJoin` on the wrapper use the default path (they can still fold on the inner SQL table).
- `EnableFolding` on `Value.NativeQuery` is connector-specific (see Microsoft’s supported list). Azure SQL uses the SQL Server connector and is in that list.
- Folding of `Table.Group` depends on the aggregations (`Table.RowCount`, `List.Sum`, …). Unusual aggregations or a custom comparer may not fold.
- Privacy levels: combining SQL with another source can buffer even when each query would fold alone. Set privacy appropriately and reduce each source before combining.
- Query folding indicators are documented for Power Query Online. Desktop relies on View Native Query, Query Diagnostics, and (in recent builds) similar step icons where present.
- Examples require network access and credentials to your Azure SQL Database; they are not executed in this repository’s CI.
- Sample tables and the 2008 `OrderDate` filter match AdventureWorksLT. Other databases need different schema, column, and date values.

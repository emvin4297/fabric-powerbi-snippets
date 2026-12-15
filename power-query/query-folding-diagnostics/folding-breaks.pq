// Query name: Folding breaks (anti-pattern)
// Same Azure SQL source as folding-friendly.pq, with steps that typically
// stop query folding. Use this only to compare View Native Query / folding
// indicators against the friendly and fixed queries. Do not use as a template.
//
// After the first breaking step, later filters and groups run in the mashup
// engine on the rows already pulled from SQL.

let
    Server = "<your-server>.database.windows.net",
    Database = "<your-db>",

    Source = Sql.Database(Server, Database),
    SalesOrderHeader = Source{[Schema = "SalesLT", Item = "SalesOrderHeader"]}[Data],

    // TRAP: Table.AddIndexColumn is not folded. The mashup engine numbers rows
    // locally, so SQL can no longer receive later WHERE / SELECT / GROUP BY.
    AddedIndex = Table.AddIndexColumn(SalesOrderHeader, "RowIndex", 0, 1, Int64.Type),

    // TRAP: Table.Buffer materialises the table in memory and prevents
    // downstream folding (Microsoft Learn: Table.Buffer). Table.StopFolding
    // also blocks downstream folding without the extra memory copy.
    BufferedEarly = Table.Buffer(AddedIndex),

    // This filter would have folded on the SQL table. After Buffer it is local.
    FilteredTooLate = Table.SelectRows(BufferedEarly, each [Status] = 5),

    // TRAP: Text.Proper ("Capitalize Each Word") does not fold on SQL.
    // Microsoft Learn (query folding indicators) uses this as the example of a
    // transform that never folds.
    Capitalized = Table.TransformColumns(
        FilteredTooLate,
        {{"SalesOrderNumber", each Text.Proper(_), type text}}
    ),

    // TRAP: Merge with a mashup-engine table (constant #table), not another
    // object from the same Sql.Database. That join cannot be a single SQL
    // statement. Combining sources can also hit the data-privacy firewall,
    // which buffers and stops folding. A join of two tables from the same
    // Azure SQL database can fold, depending on the connector and source —
    // see folding-fixed.pq and verify with View Native Query / query plan.
    LocalCustomerMap = #table(
        type table [CustomerID = Int64.Type, Segment = text],
        {
            {1, "Demo segment A"},
            {2, "Demo segment B"}
        }
    ),
    MergedAcrossSources = Table.NestedJoin(
        Capitalized,
        {"CustomerID"},
        LocalCustomerMap,
        {"CustomerID"},
        "CustomerMap",
        JoinKind.LeftOuter
    ),
    ExpandedSegment = Table.ExpandTableColumn(
        MergedAcrossSources,
        "CustomerMap",
        {"Segment"},
        {"Segment"}
    )
in
    ExpandedSegment

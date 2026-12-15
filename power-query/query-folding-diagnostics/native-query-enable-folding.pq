// Query name: Native query with EnableFolding
// Value.NativeQuery against the database navigation table (Sql.Database),
// with EnableFolding = true so later M steps can still fold as a subquery.
//
// Microsoft Learn: "Query folding on native queries".
// Supported connectors include SQL Server (Azure SQL uses Sql.Database).
// Amazon Redshift, Dataverse (enhanced compute), Google BigQuery, PostgreSQL,
// SAP HANA, and Snowflake are also listed there. Other connectors may reject
// EnableFolding or ignore it.
//
// Contrast: Sql.Database(server, database, [Query = "SELECT ..."]) runs the
// SQL but does not keep folding for subsequent M steps. Use Value.NativeQuery
// with EnableFolding = true instead when you need both native SQL and folding.
//
// Target must be the database (or the node the SQL should run on), not a
// child table. You will be asked to confirm native-query execution.

let
    Server = "<your-server>.database.windows.net",
    Database = "<your-db>",

    Source = Sql.Database(Server, Database),

    Native = Value.NativeQuery(
        Source,
        "SELECT SalesOrderID, OrderDate, CustomerID, Status, TotalDue, SalesOrderNumber "
            & "FROM SalesLT.SalesOrderHeader "
            & "WHERE Status = 5",
        null,
        [EnableFolding = true]
    ),

    // Subsequent foldable steps wrap the native SQL as a subquery when
    // EnableFolding is true. Confirm with View Native Query / query plan.
    RemovedOtherColumns = Table.SelectColumns(
        Native,
        {"CustomerID", "TotalDue", "OrderDate"}
    ),
    GroupedRows = Table.Group(
        RemovedOtherColumns,
        {"CustomerID"},
        {
            {"OrderCount", each Table.RowCount(_), Int64.Type},
            {"TotalDue", each List.Sum([TotalDue]), type number}
        }
    )
in
    GroupedRows

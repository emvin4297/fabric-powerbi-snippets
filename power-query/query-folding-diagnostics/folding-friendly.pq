// Query name: Folding friendly
// Azure SQL Database / SQL Server example with a folding-friendly step order.
// Paste into the Advanced Editor. Replace the server and database placeholders.
//
// Sample shape: AdventureWorksLT (SalesLT.SalesOrderHeader). No customer data.
// Adjust the OrderDate filter if your sample uses a different year.
//
// Expected on Azure SQL (Sql.Database): Filter, SelectColumns, and Group
// typically fold (WHERE, column list, GROUP BY). Confirm with View Native
// Query or the folding indicator — do not rely on Value.Metadata for a flag.

let
    Server = "<your-server>.database.windows.net",
    Database = "<your-db>",

    Source = Sql.Database(Server, Database),
    SalesOrderHeader = Source{[Schema = "SalesLT", Item = "SalesOrderHeader"]}[Data],

    // 1. Filter rows first (foldable WHERE). Status 5 = Shipped in AdventureWorksLT.
    FilteredRows = Table.SelectRows(
        SalesOrderHeader,
        each [Status] = 5 and [OrderDate] >= #datetime(2008, 1, 1, 0, 0, 0)
    ),

    // 2. Keep only columns the report needs (foldable SELECT list).
    RemovedOtherColumns = Table.SelectColumns(
        FilteredRows,
        {
            "SalesOrderID",
            "OrderDate",
            "CustomerID",
            "Status",
            "TotalDue",
            "SalesOrderNumber"
        }
    ),

    // 3. Aggregate at the source (foldable GROUP BY + COUNT / SUM).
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

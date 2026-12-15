// Query name: Folding fixed
// Repairs folding-breaks.pq: filter, reduce columns, and join/group at Azure
// SQL first. Index (and any other non-foldable work) runs last on the small
// aggregated result.
//
// Same-source join: SalesLT.SalesOrderHeader to SalesLT.Customer on the same
// Sql.Database connection. Whether this join folds (as a SQL LEFT JOIN) depends
// on the connector and the source. Folding indicators can be misleading: a step
// can be marked as folding even when the join is not part of the native query.
// Always verify with View Native Query ("View data source query") or the query
// plan, and check that the SQL actually contains the JOIN. In a test against a
// Fabric Lakehouse SQL analytics endpoint, the join was not part of the native
// query.

let
    Server = "<your-server>.database.windows.net",
    Database = "<your-db>",

    Source = Sql.Database(Server, Database),
    SalesOrderHeader = Source{[Schema = "SalesLT", Item = "SalesOrderHeader"]}[Data],
    Customer = Source{[Schema = "SalesLT", Item = "Customer"]}[Data],

    // Foldable work first: filter, column prune, same-source join, group.
    FilteredRows = Table.SelectRows(
        SalesOrderHeader,
        each [Status] = 5 and [OrderDate] >= #datetime(2008, 1, 1, 0, 0, 0)
    ),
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
    CustomerSlim = Table.SelectColumns(Customer, {"CustomerID", "CompanyName"}),
    MergedCustomer = Table.NestedJoin(
        RemovedOtherColumns,
        {"CustomerID"},
        CustomerSlim,
        {"CustomerID"},
        "Customer",
        JoinKind.LeftOuter
    ),
    ExpandedCustomer = Table.ExpandTableColumn(
        MergedCustomer,
        "Customer",
        {"CompanyName"},
        {"CompanyName"}
    ),
    GroupedRows = Table.Group(
        ExpandedCustomer,
        {"CustomerID", "CompanyName"},
        {
            {"OrderCount", each Table.RowCount(_), Int64.Type},
            {"TotalDue", each List.Sum([TotalDue]), type number}
        }
    ),

    // Non-foldable work last (only if you still need an index on the result).
    AddedIndex = Table.AddIndexColumn(GroupedRows, "RowIndex", 0, 1, Int64.Type)
in
    AddedIndex

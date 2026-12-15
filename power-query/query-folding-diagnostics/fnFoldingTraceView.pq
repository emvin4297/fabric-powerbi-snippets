// Query name: fnFoldingTraceView
// Paste this file as a blank query. It returns a function that wraps a table
// in Table.View (official M) and records which foldable handlers the mashup
// engine invoked.
//
// This is the same extension point custom connectors use to implement folding
// (Microsoft Learn: Table.View, TripPin "Basic Query Folding").
//
// What it tells you
//   If a later Table.SelectRows / SelectColumns / FirstN / Skip / Sort is
//   offered to the view, the matching On* handler runs and the event is
//   appended to Value.Metadata(result)[FoldingTrace]. Table.RowCount invokes
//   GetRowCount, which is only written to the Diagnostics.Trace output; it is
//   not logged in FoldingTrace, because GetRowCount returns a number.
//   Operations with no handler (Table.AddIndexColumn, Table.Buffer,
//   Table.TransformColumns with Text.Proper, cross-source merges, …) fall
//   through to the default behaviour on the inner table.
//
// What it does not tell you
//   Wrapping a Sql.Database table intercepts the connector's own view.
//   Handlers re-apply the operation to the inner table so SQL folding can
//   continue underneath, but folding indicators on the wrapper may differ
//   from the unwrapped query. Confirm the original query with View Native
//   Query or the query plan. FoldingTrace is metadata this function attaches
//   with the `meta` operator — not a connector-provided field.
//   Limitation: the FoldingTrace meta record may be null in Dataflow Gen2,
//   because the engine does not propagate the metadata there. The
//   Diagnostics.Trace output still works; use it (or View Native Query / the
//   query plan on the original query) when FoldingTrace is null.
//
// Handler signatures match Microsoft Learn (TripPin Table.View lesson):
//   GetType, GetRows, GetRowCount, OnTake, OnSkip, OnSelectColumns,
//   OnSelectRows, OnSort.
// OnGroup / OnJoin / OnAddColumn are not implemented here (signatures and
// foldability are connector-specific); unhandled ops use the default path.
//
// Invoke:
//   Traced = fnFoldingTraceView(SalesOrderHeader),
//   Filtered = Table.SelectRows(Traced, each [Status] = 5),
//   Log = Value.Metadata(Filtered)[FoldingTrace]
//
// Diagnostics.Trace writes the same handler name when query tracing is on
// (View > Query Diagnostics in Power BI Desktop). If tracing is off, the
// call is a no-op and still returns the value.

(inner as table) as table =>
let
    View = (state as record) as table =>
        let
            // Do not name this identifier `Table` — that would shadow Table.* functions.
            CurrentTable = state[CurrentTable],
            Events = state[Events],

            Append = (handler as text, detail as text) as list =>
                Events & {[
                    handler = handler,
                    detail = detail
                ]},

            Next = (handler as text, detail as text, nextTable as table) as table =>
                Diagnostics.Trace(
                    TraceLevel.Information,
                    "fnFoldingTraceView " & handler & ": " & detail,
                    () => @View([
                        CurrentTable = nextTable,
                        Events = Append(handler, detail)
                    ]),
                    true
                ),

            Result = Table.View(
                CurrentTable,
                [
                    GetType = () => Value.Type(CurrentTable),

                    GetRows = () => CurrentTable,

                    // Table.RowCount. On SQL this often folds to COUNT(*).
                    GetRowCount = () =>
                        Diagnostics.Trace(
                            TraceLevel.Information,
                            "fnFoldingTraceView GetRowCount",
                            Table.RowCount(CurrentTable),
                            false
                        ),

                    // Table.FirstN / preview top-N. On SQL this often folds to TOP / OFFSET FETCH.
                    OnTake = (count as number) as table =>
                        Next(
                            "OnTake",
                            "Table.FirstN / top " & Number.ToText(count),
                            Table.FirstN(CurrentTable, count)
                        ),

                    // Table.Skip.
                    OnSkip = (count as number) as table =>
                        Next(
                            "OnSkip",
                            "Table.Skip " & Number.ToText(count),
                            Table.Skip(CurrentTable, count)
                        ),

                    // Table.SelectColumns. On SQL this often folds to a column list.
                    OnSelectColumns = (columns as list) as table =>
                        Next(
                            "OnSelectColumns",
                            Text.Combine(List.Transform(columns, Text.From), ", "),
                            Table.SelectColumns(CurrentTable, columns)
                        ),

                    // Table.SelectRows. On SQL this often folds to WHERE when the
                    // predicate has a SQL equivalent.
                    OnSelectRows = (condition as function) as table =>
                        Next(
                            "OnSelectRows",
                            "Table.SelectRows predicate",
                            Table.SelectRows(CurrentTable, condition)
                        ),

                    // Table.Sort. `order` is a list of [Name = text, Order = Order.Ascending | Order.Descending].
                    OnSort = (order as list) as table =>
                        Next(
                            "OnSort",
                            "Table.Sort " & Text.Combine(
                                List.Transform(order, each _[Name]),
                                ", "
                            ),
                            Table.Sort(
                                CurrentTable,
                                List.Transform(order, each {_[Name], _[Order]})
                            )
                        )
                ]
            )
        in
            Result meta [FoldingTrace = Events]
in
    View([
        CurrentTable = inner,
        Events = {}
    ])

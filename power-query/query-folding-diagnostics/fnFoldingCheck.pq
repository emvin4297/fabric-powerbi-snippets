// Query name: fnFoldingCheck
// Paste this file as a blank query in Power BI Desktop, Dataflows Gen2, or
// Power Query Online (Advanced Editor). The query must return this function.
//
// Reports what Power Query M actually exposes for a table step: Value.Metadata
// on the value and on Value.Type(step). It does not invent a boolean "folds"
// flag — that is not a documented M API.
//
// Ground truth in the editor (connector-dependent):
//   - Query folding indicators next to Applied steps (Power Query Online)
//   - Right-click a step > View Native Query (SQL Server / Azure SQL, among others)
//   - Query plan (Power Query Online / Dataflows)
//
// Invoke after you have a table step, for example:
//   fnFoldingCheck(FilteredRows, "Filtered rows")
//
// Metadata keys differ by connector and host. Sql.Database commonly returns an
// empty record []; that does not mean folding failed.

(step as table, optional stepName as nullable text) as table =>
let
    Name = if stepName = null then "(unnamed step)" else stepName,

    ValueMeta = Value.Metadata(step),
    TypeMeta = Value.Metadata(Value.Type(step)),
    ValueFields = Record.FieldNames(ValueMeta),
    TypeFields = Record.FieldNames(TypeMeta),
    ColumnNames = Table.ColumnNames(step),

    // Render a metadata record without assuming field names or types.
    // Nested tables/lists are summarised, not fully expanded.
    SerializeRecord = (r as record) as text =>
        let
            names = Record.FieldNames(r),
            pairs = List.Transform(
                names,
                (n as text) as text =>
                    let
                        v = Record.Field(r, n),
                        rendered =
                            if v is text then
                                v
                            else if v is logical then
                                (if v then "true" else "false")
                            else if v is number then
                                Number.ToText(v)
                            else if v = null then
                                "null"
                            else if v is list then
                                "list(" & Number.ToText(List.Count(v)) & " items)"
                            else if v is record then
                                "record(" & Text.Combine(Record.FieldNames(v), ", ") & ")"
                            else if v is table then
                                "table"
                            else if v is type then
                                "type"
                            else if v is function then
                                "function"
                            else
                                "other"
                    in
                        n & " = " & rendered
            )
        in
            if List.Count(names) = 0 then
                "(empty record [])"
            else
                Text.Combine(pairs, "; "),

    Rows = {
        [
            check = "step_name",
            result = Name,
            notes = "Label passed by the caller. Not read from the engine."
        ],
        [
            check = "value_metadata_fields",
            result = if List.Count(ValueFields) = 0 then "(none)" else Text.Combine(ValueFields, ", "),
            notes = "Record.FieldNames(Value.Metadata(step)). Keys are connector-specific. Sql.Database often has none."
        ],
        [
            check = "value_metadata",
            result = SerializeRecord(ValueMeta),
            notes = "Raw Value.Metadata(step). Do not assume fields named IsFolded, QueryFolding, or NativeQuery exist."
        ],
        [
            check = "type_metadata_fields",
            result = if List.Count(TypeFields) = 0 then "(none)" else Text.Combine(TypeFields, ", "),
            notes = "Record.FieldNames(Value.Metadata(Value.Type(step))). Also connector-specific."
        ],
        [
            check = "type_metadata",
            result = SerializeRecord(TypeMeta),
            notes = "Raw Value.Metadata(Value.Type(step))."
        ],
        [
            check = "column_count",
            result = Number.ToText(List.Count(ColumnNames)),
            notes = "From Table.ColumnNames. Schema can be answered without pulling every row."
        ],
        [
            check = "columns",
            result = Text.Combine(ColumnNames, ", "),
            notes = "Column list at this step."
        ],
        [
            check = "how_to_confirm_folding",
            result = "Editor: folding indicators, View Native Query, query plan",
            notes = "M has no documented API that returns whether a SQL/ODBC/OData step folded. Use fnFoldingTraceView to see which later operations the engine still offers as Table.View handlers. Use Value.NativeQuery(..., [EnableFolding = true]) to keep folding on a native SQL statement (supported connectors only)."
        ]
    },

    Result = Table.FromRecords(
        Rows,
        type table [check = text, result = text, notes = text]
    )
in
    Result

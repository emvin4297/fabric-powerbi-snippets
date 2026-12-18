// Query name: DimDate
// Paste this file as a blank query after fnDynamicDateTable exists in the
// same Power BI Desktop file or Dataflow Gen2. It returns a ready-to-mark
// date table for 2024-01-01 .. 2027-12-31, fiscal year starting in April,
// public holidays for North Rhine-Westphalia (NW).
//
// Calendar year, nationwide holidays only (omit optional parameters):
//   fnDynamicDateTable(#date(2024, 1, 1), #date(2027, 12, 31))
//
// Dynamic range from a fact table — full calendar years covering min/max
// date. Replace FactSales / OrderDate, then use this instead of the static
// call below:
//
//   let
//       MinDate = Date.From(List.Min(FactSales[OrderDate])),
//       MaxDate = Date.From(List.Max(FactSales[OrderDate])),
//       StartDate = #date(Date.Year(MinDate), 1, 1),
//       EndDate = #date(Date.Year(MaxDate), 12, 31),
//       Source = fnDynamicDateTable(StartDate, EndDate, 4, "NW")
//   in
//       Source
//
// See README.md for Bundesland codes, sort-by columns, and the UTC note
// for DateTime.LocalNow() in Power BI Service / Fabric Dataflow Gen2.

let
    Source = fnDynamicDateTable(#date(2024, 1, 1), #date(2027, 12, 31), 4, "NW")
in
    Source

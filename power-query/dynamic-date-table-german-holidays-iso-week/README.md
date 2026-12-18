# Dynamic Date Table in Power Query (Fiscal Year, Working Days, German Public Holidays & ISO Week)

> **Kurzbeschreibung (DE):** Wiederverwendbare Power-Query-M-Funktion für eine lückenlose Datumstabelle ohne externe API: konfigurierbares Geschäftsjahr (Fiscal Year), bundeslandspezifische deutsche Feiertage für alle 16 Bundesländer (inkl. Osterformel und Duplikatschutz), Arbeitstage-Flags, ISO-8601-Kalenderwochen und relative Offsets.

![Dynamic Date Table Architecture](diagram.png)

## Problem

Semantic models and Dataflow Gen2 outputs still need a **contiguous daily date table** for time intelligence, fiscal reporting, ISO week grouping, and working-day measures. Spreadsheet calendars drift, have gaps, and are hard to reuse. Web.Contents holiday APIs add refresh credentials, privacy boundaries, and a dependency that Dataflow Gen2 does not need. Locale-dependent `Date.WeekOfYear` does not implement ISO-8601 (Thursday-anchored) weeks. German public holidays differ by Bundesland, and two holidays can fall on the same date (for example Christi Himmelfahrt on 1 May), which duplicates dimension rows if you join without grouping.

## Best-Practice Solution

Keep **one pasteable M function** that builds DimDate entirely in the mashup engine:

1. **`fnDynamicDateTable.pq`** — `(StartDate, EndDate, optional FiscalYearStartMonth, optional FederalState) as table`. Validates the range, fiscal start month (1–12), and Bundesland code; generates a daily spine with `List.Dates`; adds calendar, ISO-8601 week, fiscal, holiday, working-day, and relative-offset columns; groups holidays by date (`Text.Combine` on names) before a left join so DimDate never duplicates a day; sorts by `Date` and applies `Table.TransformColumnTypes`.
2. **`DimDate_Example.pq`** — ready-to-paste query `fnDynamicDateTable(#date(2024, 1, 1), #date(2027, 12, 31), 4, "NW")`, plus a commented pattern that derives full calendar years from a fact table's min/max date.

Easter Sunday uses the Anonymous Gregorian algorithm (Meeus/Jones/Butcher) in pure M. Nationwide holidays are always applied; state holidays are added only when `FederalState` is a two-letter code. `FederalState = "ALL"` (the default) flags **nationwide** holidays only, not the union of all 16 states.

Mark the loaded table as a **date table** on `Date` and set the sort-by columns listed below before you build time-intelligence measures.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `StartDate` | `date` | required | Inclusive first date. Must be on or before `EndDate`. |
| `EndDate` | `date` | required | Inclusive last date. |
| `FiscalYearStartMonth` | `nullable number` | `1` (January) | Calendar month in which the fiscal year starts (`1`–`12`). Non-integers are rounded down. `1` keeps `FiscalYear` equal to `Year`. `4` is an April–March year labelled by the **ending** calendar year (April 2026 → `FY2027`). |
| `FederalState` | `nullable text` | `"ALL"` | `"ALL"` or a German two-letter Bundesland code (case-insensitive, trimmed). Null or blank also means `"ALL"`. |

Invalid inputs raise `Error.Record`: `InvalidDateRange`, `InvalidFiscalYearStartMonth`, or `InvalidFederalState`.

### Bundesland codes (`FederalState`)

| Code | State |
| --- | --- |
| `ALL` | Nationwide holidays only (default) |
| `BW` | Baden-Württemberg |
| `BY` | Bavaria (Bayern) |
| `BE` | Berlin |
| `BB` | Brandenburg |
| `HB` | Bremen |
| `HH` | Hamburg |
| `HE` | Hesse (Hessen) |
| `MV` | Mecklenburg-Vorpommern |
| `NI` | Lower Saxony (Niedersachsen) |
| `NW` | North Rhine-Westphalia (Nordrhein-Westfalen) |
| `RP` | Rhineland-Palatinate (Rheinland-Pfalz) |
| `SL` | Saarland |
| `SN` | Saxony (Sachsen) |
| `ST` | Saxony-Anhalt (Sachsen-Anhalt) |
| `SH` | Schleswig-Holstein |
| `TH` | Thuringia (Thüringen) |

### Nationwide holidays (always included)

Neujahr (1 Jan), Karfreitag (Easter − 2), Ostermontag (Easter + 1), Tag der Arbeit (1 May), Christi Himmelfahrt (Easter + 39), Pfingstmontag (Easter + 50), Tag der Deutschen Einheit (3 Oct), 1. Weihnachtstag (25 Dec), 2. Weihnachtstag (26 Dec).

### State holidays (when `FederalState` is not `ALL`)

| Holiday | Date rule | States |
| --- | --- | --- |
| Heilige Drei Könige | 6 Jan | BW, BY, ST |
| Internationaler Frauentag | 8 Mar | BE, MV |
| Ostersonntag | Easter Sunday | BB |
| Pfingstsonntag | Easter + 49 | BB |
| Fronleichnam | Easter + 60 | BW, BY, HE, NW, RP, SL |
| Mariä Himmelfahrt | 15 Aug | SL |
| Weltkindertag | 20 Sep | TH |
| Reformationstag | 31 Oct | BB, HB, HH, MV, NI, SN, ST, SH, TH |
| Allerheiligen | 1 Nov | BW, BY, NW, RP, SL |
| Buß- und Bettag | Wednesday before 23 Nov | SN |

## Column Reference

| Column | Type | Description |
| --- | --- | --- |
| `Date` | date | Daily grain. Mark this as the date table column. |
| `DateKey` | Int64 | `Year * 10000 + Month * 100 + Day` (e.g. `20260115`). |
| `Year` | Int64 | Calendar year. |
| `Quarter` | Int64 | Calendar quarter `1`–`4`. |
| `QuarterLabel` | text | `Q1` ... `Q4`. |
| `YearQuarter` | text | `2026-Q1`. |
| `YearQuarterSort` | Int64 | `Year * 10 + Quarter`. |
| `Month` | Int64 | Calendar month `1`–`12`. |
| `MonthName` | text | `Date.MonthName(..., "en-US")` (e.g. January). |
| `MonthShort` | text | First three characters of `MonthName` (e.g. Jan). |
| `YearMonth` | text | `2026-01`. |
| `YearMonthSort` | Int64 | `Year * 100 + Month`. |
| `DayOfMonth` | Int64 | Day of month `1`–`31`. |
| `DayOfWeek` | Int64 | Monday = `1` ... Sunday = `7`. |
| `DayName` | text | `Date.DayOfWeekName(..., "en-US")` (e.g. Monday). |
| `DayShort` | text | First three characters of `DayName` (e.g. Mon). |
| `IsWeekend` | logical | `DayOfWeek >= 6` (Saturday or Sunday). |
| `ISOYear` | Int64 | ISO-8601 year of the Thursday in the same week. |
| `ISOWeek` | Int64 | ISO-8601 week `1`–`53`. |
| `ISOYearWeek` | text | `2026-W01`. |
| `ISOYearWeekSort` | Int64 | `ISOYear * 100 + ISOWeek`. |
| `FiscalMonth` | Int64 | Month index `1`–`12` inside the fiscal year. |
| `FiscalQuarter` | Int64 | Fiscal quarter `1`–`4`. |
| `FiscalYear` | Int64 | Fiscal year number (ending-year convention when `FiscalYearStartMonth > 1`). |
| `FiscalYearLabel` | text | `FY2027`. |
| `FiscalQuarterLabel` | text | `FY2027-Q1`. |
| `FiscalYearMonthSort` | Int64 | `FiscalYear * 100 + FiscalMonth`. |
| `HolidayName` | nullable text | German holiday name(s); `null` when not a public holiday. Overlaps are joined with ` / `. |
| `IsPublicHoliday` | logical | `HolidayName <> null`. |
| `IsWorkingDay` | logical | Not weekend and not a public holiday. |
| `WorkingDayFlag` | Int64 | `1` if working day, else `0` (easy to sum). |
| `RelativeDayOffset` | Int64 | `Date - Today` in days (`0` = today). |
| `RelativeMonthOffset` | Int64 | Month offset vs. today (`0` = current month). |
| `RelativeYearOffset` | Int64 | Year offset vs. today (`0` = current year). |
| `IsCurrentMonth` | logical | `RelativeMonthOffset = 0`. |
| `IsCurrentYear` | logical | `RelativeYearOffset = 0`. |

`Today` is `Date.From(DateTime.LocalNow())` inside the function; it is **not** a column.

ISO week uses the Thursday-anchored rule: `dow = Date.DayOfWeek(d, Day.Monday) + 1`, `thursday = Date.AddDays(d, 4 - dow)`, then year and week from that Thursday. That is independent of the mashup locale.

## Usage

### Power BI Desktop

1. **Home → Get data → Blank query**. Open **Advanced Editor**, paste `fnDynamicDateTable.pq`, name the query `fnDynamicDateTable`.
2. New blank query named `DimDate`. Paste `DimDate_Example.pq` (or call the function with your range, fiscal month, and state).
3. Close and apply. In **Model** view, mark `DimDate` as a **date table** on `Date`.
4. Set **Sort by column**:
   - `MonthName` (and `MonthShort`) → `Month`
   - `YearMonth` → `YearMonthSort`
   - `QuarterLabel` → `Quarter`
   - `YearQuarter` → `YearQuarterSort`
   - `ISOYearWeek` → `ISOYearWeekSort`
   - `DayName` (and `DayShort`) → `DayOfWeek`
   - `FiscalYearLabel` → `FiscalYear`
   - `FiscalQuarterLabel` → `FiscalYearMonthSort` (or sort by `FiscalYear` then `FiscalQuarter` in visuals)
5. Create a relationship from fact dates to `DimDate[Date]` (single, one-to-many).

### Fabric Dataflow Gen2

1. Create or open a **Dataflow Gen2** in the workspace. Add a blank query, paste `fnDynamicDateTable.pq`, name it `fnDynamicDateTable`.
2. Add another query, paste `DimDate_Example.pq` (adjust `StartDate` / `EndDate` / fiscal month / state).
3. Set a destination (Lakehouse table, Warehouse, or semantic model staging). Choose replace or merge as appropriate for a full calendar reload.
4. Publish and refresh. After the table lands in a semantic model, mark it as a date table and apply the same sort-by columns as in Desktop.

Do not fold this query back to a SQL source: the spine and holidays are mashup-engine calculations, which is expected for a generated calendar.

## Important Notes

- **Date table and sort-by.** Time intelligence (`DATESYTD`, `SAMEPERIODLASTYEAR`, ...) requires a marked date table on `Date` with no gaps. Text labels used on axes (`MonthName`, `YearMonth`, `ISOYearWeek`, `FiscalQuarterLabel`, `DayName`) must sort by their numeric keys or months/weeks appear in alphabetical order.
- **Regional and historical holiday nuances.** The function encodes **statewide statutory** holidays. It does **not** cover municipal or one-off exceptions, including: Mariä Himmelfahrt in predominantly Catholic municipalities of **BY** (only **SL** is statewide, so `BY` does not get 15 Aug here); Fronleichnam in selected municipalities of **SN** / **TH** (not flagged for those states); **Augsburger Friedensfest** (8 Aug, city of Augsburg only); **Internationaler Frauentag** in **MV** from **2023** (no year gate — earlier MV years would still show 8 Mar); one-off regional holidays such as **8 May 2025** in **BE**. Reformationstag as a regular holiday in HB, HH, NI, and SH dates from 2018; 2017 was a nationwide 500th-anniversary exception (not modelled). Review legal sources if you need municipal coverage or a historical series.
- **`DateTime.LocalNow()` timezone.** Relative columns (`RelativeDayOffset`, `IsCurrentMonth`, ...) use `Date.From(DateTime.LocalNow())`. In Power BI Desktop that is the local machine timezone. In **Power BI Service** and **Fabric Dataflow Gen2** the mashup host runs in **UTC**. Near midnight UTC (01:00 Europe/Berlin in CET, 02:00 in CEST) "today" can already be the next calendar day in Germany. M has no IANA `Europe/Berlin` database. To pin "today" to Central European time, replace `Today` with a UTC offset, for example `Date.From(DateTimeZone.RemoveZone(DateTimeZone.SwitchZone(DateTimeZone.UtcNow(), 1)))` in CET, or `2` during CEST (switch the offset when DST starts/ends).
- **Duplicate-safe holiday join.** Holidays are grouped by `Date` with `Text.Combine([HolidayName], " / ")` before the left join. If Christi Himmelfahrt falls on Tag der Arbeit, DimDate still has one row and `HolidayName` contains both names.
- **Calendar names vs. holiday names.** `MonthName` / `DayName` use `"en-US"` as specified. Holiday names stay in German (official designations).
- **Range size.** Choose `StartDate` / `EndDate` to cover facts plus a buffer (typical: two prior years through one future year). Very long ranges are valid but larger to refresh.

## Prerequisites

- Power BI Desktop, a Fabric **Dataflow Gen2**, or Power Query Online, with permission to paste M in the Advanced Editor.
- For the commented dynamic-range example: a fact query in the same file with a date column (the example uses `FactSales[OrderDate]` as a placeholder).

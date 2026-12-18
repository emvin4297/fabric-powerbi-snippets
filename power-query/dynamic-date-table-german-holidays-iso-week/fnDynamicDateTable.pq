// Query name: fnDynamicDateTable
// Paste this file as a blank query in Power BI Desktop, Dataflow Gen2, or
// Power Query Online (Advanced Editor). The query must return this function.
//
// Builds a contiguous date table (DimDate) in 100% Power Query M — no
// external API: standard calendar attributes, ISO-8601 weeks (Thursday-
// anchored, locale-independent), configurable fiscal year, German public
// holidays (nationwide plus optional Bundesland), working-day flags, and
// relative day/month/year offsets.
//
// Invoke:
//   fnDynamicDateTable(#date(2024, 1, 1), #date(2027, 12, 31), 4, "NW")
//
// Parameters:
//   StartDate, EndDate           inclusive range (StartDate <= EndDate)
//   FiscalYearStartMonth         1..12; null defaults to 1 (calendar year)
//   FederalState                 "ALL" (nationwide only) or a two-letter
//                                Bundesland code (BW, BY, BE, BB, HB, HH,
//                                HE, MV, NI, NW, RP, SL, SN, ST, SH, TH)

(StartDate as date, EndDate as date, optional FiscalYearStartMonth as nullable number, optional FederalState as nullable text) as table =>
let
    fyStart =
        if FiscalYearStartMonth = null then
            1
        else
            Number.RoundDown(FiscalYearStartMonth),

    stateCode =
        if FederalState = null or Text.Trim(FederalState) = "" then
            "ALL"
        else
            Text.Upper(Text.Trim(FederalState)),

    ValidStateCodes = {
        "ALL",
        "BW", "BY", "BE", "BB", "HB", "HH", "HE", "MV",
        "NI", "NW", "RP", "SL", "SN", "ST", "SH", "TH"
    },

    Guard =
        if StartDate > EndDate then
            error Error.Record("InvalidDateRange", "StartDate must be on or before EndDate.")
        else if fyStart < 1 or fyStart > 12 then
            error Error.Record(
                "InvalidFiscalYearStartMonth",
                "FiscalYearStartMonth must be a whole number between 1 and 12."
            )
        else if not List.Contains(ValidStateCodes, stateCode) then
            error Error.Record(
                "InvalidFederalState",
                "FederalState must be ""ALL"" or one of the 16 German two-letter Bundesland codes: BW, BY, BE, BB, HB, HH, HE, MV, NI, NW, RP, SL, SN, ST, SH, TH."
            )
        else
            true,

    // ----- Date spine (contiguous daily grain) -----
    DayCount = if Guard then Duration.Days(EndDate - StartDate) + 1 else null,
    DateList = List.Dates(StartDate, DayCount, #duration(1, 0, 0, 0)),
    Spine = Table.FromColumns({DateList}, type table [Date = date]),

    // ----- Standard calendar columns -----
    AddCalendar = Table.AddColumn(
        Spine,
        "Cal",
        each
            let
                d = [Date],
                yr = Date.Year(d),
                mo = Date.Month(d),
                dy = Date.Day(d),
                q = Date.QuarterOfYear(d),
                dow = Date.DayOfWeek(d, Day.Monday) + 1,
                monthName = Date.MonthName(d, "en-US"),
                dayName = Date.DayOfWeekName(d, "en-US")
            in
                [
                    DateKey = yr * 10000 + mo * 100 + dy,
                    Year = yr,
                    Quarter = q,
                    QuarterLabel = "Q" & Text.From(q),
                    YearQuarter = Text.From(yr) & "-Q" & Text.From(q),
                    YearQuarterSort = yr * 10 + q,
                    Month = mo,
                    MonthName = monthName,
                    MonthShort = Text.Start(monthName, 3),
                    YearMonth = Text.From(yr) & "-" & Text.PadStart(Text.From(mo), 2, "0"),
                    YearMonthSort = yr * 100 + mo,
                    DayOfMonth = dy,
                    DayOfWeek = dow,
                    DayName = dayName,
                    DayShort = Text.Start(dayName, 3),
                    IsWeekend = dow >= 6
                ]
    ),
    CalendarExpanded = Table.ExpandRecordColumn(
        AddCalendar,
        "Cal",
        {
            "DateKey", "Year", "Quarter", "QuarterLabel", "YearQuarter", "YearQuarterSort",
            "Month", "MonthName", "MonthShort", "YearMonth", "YearMonthSort",
            "DayOfMonth", "DayOfWeek", "DayName", "DayShort", "IsWeekend"
        }
    ),

    // ----- ISO-8601 week (Thursday-anchored, locale-independent) -----
    AddIso = Table.AddColumn(
        CalendarExpanded,
        "ISO",
        each
            let
                d = [Date],
                dow = Date.DayOfWeek(d, Day.Monday) + 1,
                thursday = Date.AddDays(d, 4 - dow),
                isoYear = Date.Year(thursday),
                isoWeek = Number.IntegerDivide(Duration.Days(thursday - #date(isoYear, 1, 1)), 7) + 1
            in
                [
                    ISOYear = isoYear,
                    ISOWeek = isoWeek,
                    ISOYearWeek = Text.From(isoYear) & "-W" & Text.PadStart(Text.From(isoWeek), 2, "0"),
                    ISOYearWeekSort = isoYear * 100 + isoWeek
                ]
    ),
    IsoExpanded = Table.ExpandRecordColumn(
        AddIso,
        "ISO",
        {"ISOYear", "ISOWeek", "ISOYearWeek", "ISOYearWeekSort"}
    ),

    // ----- Fiscal year (fyStart = 1 keeps calendar year) -----
    AddFiscal = Table.AddColumn(
        IsoExpanded,
        "FY",
        each
            let
                fiscalMonth = Number.Mod([Month] - fyStart + 12, 12) + 1,
                fiscalQuarter = Number.IntegerDivide(fiscalMonth - 1, 3) + 1,
                fiscalYear =
                    if fyStart = 1 then
                        [Year]
                    else if [Month] >= fyStart then
                        [Year] + 1
                    else
                        [Year]
            in
                [
                    FiscalMonth = fiscalMonth,
                    FiscalQuarter = fiscalQuarter,
                    FiscalYear = fiscalYear,
                    FiscalYearLabel = "FY" & Text.From(fiscalYear),
                    FiscalQuarterLabel = "FY" & Text.From(fiscalYear) & "-Q" & Text.From(fiscalQuarter),
                    FiscalYearMonthSort = fiscalYear * 100 + fiscalMonth
                ]
    ),
    FiscalExpanded = Table.ExpandRecordColumn(
        AddFiscal,
        "FY",
        {
            "FiscalMonth", "FiscalQuarter", "FiscalYear",
            "FiscalYearLabel", "FiscalQuarterLabel", "FiscalYearMonthSort"
        }
    ),

    // ----- German public holidays (pure M; Meeus/Jones/Butcher Easter) -----
    fnEasterSunday = (y as number) as date =>
        let
            a = Number.Mod(y, 19),
            b = Number.IntegerDivide(y, 100),
            c = Number.Mod(y, 100),
            d = Number.IntegerDivide(b, 4),
            e = Number.Mod(b, 4),
            f = Number.IntegerDivide(b + 8, 25),
            g = Number.IntegerDivide(b - f + 1, 3),
            h = Number.Mod(19 * a + b - d - g + 15, 30),
            i = Number.IntegerDivide(c, 4),
            k = Number.Mod(c, 4),
            l = Number.Mod(32 + 2 * e + 2 * i - h - k, 7),
            m = Number.IntegerDivide(a + 11 * h + 22 * l, 451),
            month = Number.IntegerDivide(h + l - 7 * m + 114, 31),
            day = Number.Mod(h + l - 7 * m + 114, 31) + 1
        in
            #date(y, month, day),

    fnHolidaysForYear = (y as number) as list =>
        let
            easter = fnEasterSunday(y),
            nationwide = {
                [Date = #date(y, 1, 1), HolidayName = "Neujahr"],
                [Date = Date.AddDays(easter, -2), HolidayName = "Karfreitag"],
                [Date = Date.AddDays(easter, 1), HolidayName = "Ostermontag"],
                [Date = #date(y, 5, 1), HolidayName = "Tag der Arbeit"],
                [Date = Date.AddDays(easter, 39), HolidayName = "Christi Himmelfahrt"],
                [Date = Date.AddDays(easter, 50), HolidayName = "Pfingstmontag"],
                [Date = #date(y, 10, 3), HolidayName = "Tag der Deutschen Einheit"],
                [Date = #date(y, 12, 25), HolidayName = "1. Weihnachtstag"],
                [Date = #date(y, 12, 26), HolidayName = "2. Weihnachtstag"]
            },
            bussUndBettag = Date.AddDays(
                #date(y, 11, 22),
                -Number.Mod(Date.DayOfWeek(#date(y, 11, 22), Day.Wednesday), 7)
            ),
            regional = {
                [Date = #date(y, 1, 6), HolidayName = "Heilige Drei Könige", States = {"BW", "BY", "ST"}],
                [Date = #date(y, 3, 8), HolidayName = "Internationaler Frauentag", States = {"BE", "MV"}],
                [Date = easter, HolidayName = "Ostersonntag", States = {"BB"}],
                [Date = Date.AddDays(easter, 49), HolidayName = "Pfingstsonntag", States = {"BB"}],
                [Date = Date.AddDays(easter, 60), HolidayName = "Fronleichnam", States = {"BW", "BY", "HE", "NW", "RP", "SL"}],
                [Date = #date(y, 8, 15), HolidayName = "Mariä Himmelfahrt", States = {"SL"}],
                [Date = #date(y, 9, 20), HolidayName = "Weltkindertag", States = {"TH"}],
                [Date = #date(y, 10, 31), HolidayName = "Reformationstag", States = {"BB", "HB", "HH", "MV", "NI", "SN", "ST", "SH", "TH"}],
                [Date = #date(y, 11, 1), HolidayName = "Allerheiligen", States = {"BW", "BY", "NW", "RP", "SL"}],
                [Date = bussUndBettag, HolidayName = "Buß- und Bettag", States = {"SN"}]
            },
            selectedRegional =
                if stateCode = "ALL" then
                    {}
                else
                    List.Transform(
                        List.Select(regional, each List.Contains([States], stateCode)),
                        each Record.SelectFields(_, {"Date", "HolidayName"})
                    )
        in
            nationwide & selectedRegional,

    YearList = {Date.Year(StartDate)..Date.Year(EndDate)},
    HolidayRecords = List.Combine(List.Transform(YearList, fnHolidaysForYear)),
    HolidayTable = Table.FromRecords(HolidayRecords),
    // Deduplicate overlapping holidays (e.g. Christi Himmelfahrt on 1 May).
    HolidayDeduped = Table.Group(
        HolidayTable,
        {"Date"},
        {{"HolidayName", each Text.Combine([HolidayName], " / "), type text}}
    ),
    HolidayJoined = Table.NestedJoin(
        FiscalExpanded,
        {"Date"},
        HolidayDeduped,
        {"Date"},
        "HolidayRows",
        JoinKind.LeftOuter
    ),
    HolidayExpanded = Table.ExpandTableColumn(
        HolidayJoined,
        "HolidayRows",
        {"HolidayName"},
        {"HolidayName"}
    ),

    // ----- Working days and relative offsets -----
    Today = Date.From(DateTime.LocalNow()),
    AddFlags = Table.AddColumn(
        HolidayExpanded,
        "Flags",
        each
            let
                isHoliday = [HolidayName] <> null,
                isWorking = not [IsWeekend] and not isHoliday,
                relMonth = ([Year] - Date.Year(Today)) * 12 + ([Month] - Date.Month(Today)),
                relYear = [Year] - Date.Year(Today)
            in
                [
                    IsPublicHoliday = isHoliday,
                    IsWorkingDay = isWorking,
                    WorkingDayFlag = if isWorking then 1 else 0,
                    RelativeDayOffset = Duration.Days([Date] - Today),
                    RelativeMonthOffset = relMonth,
                    RelativeYearOffset = relYear,
                    IsCurrentMonth = relMonth = 0,
                    IsCurrentYear = relYear = 0
                ]
    ),
    FlagsExpanded = Table.ExpandRecordColumn(
        AddFlags,
        "Flags",
        {
            "IsPublicHoliday", "IsWorkingDay", "WorkingDayFlag",
            "RelativeDayOffset", "RelativeMonthOffset", "RelativeYearOffset",
            "IsCurrentMonth", "IsCurrentYear"
        }
    ),

    Sorted = Table.Sort(FlagsExpanded, {{"Date", Order.Ascending}}),
    Typed = Table.TransformColumnTypes(
        Sorted,
        {
            {"Date", type date},
            {"DateKey", Int64.Type},
            {"Year", Int64.Type},
            {"Quarter", Int64.Type},
            {"QuarterLabel", type text},
            {"YearQuarter", type text},
            {"YearQuarterSort", Int64.Type},
            {"Month", Int64.Type},
            {"MonthName", type text},
            {"MonthShort", type text},
            {"YearMonth", type text},
            {"YearMonthSort", Int64.Type},
            {"DayOfMonth", Int64.Type},
            {"DayOfWeek", Int64.Type},
            {"DayName", type text},
            {"DayShort", type text},
            {"IsWeekend", type logical},
            {"ISOYear", Int64.Type},
            {"ISOWeek", Int64.Type},
            {"ISOYearWeek", type text},
            {"ISOYearWeekSort", Int64.Type},
            {"FiscalMonth", Int64.Type},
            {"FiscalQuarter", Int64.Type},
            {"FiscalYear", Int64.Type},
            {"FiscalYearLabel", type text},
            {"FiscalQuarterLabel", type text},
            {"FiscalYearMonthSort", Int64.Type},
            {"HolidayName", type nullable text},
            {"IsPublicHoliday", type logical},
            {"IsWorkingDay", type logical},
            {"WorkingDayFlag", Int64.Type},
            {"RelativeDayOffset", Int64.Type},
            {"RelativeMonthOffset", Int64.Type},
            {"RelativeYearOffset", Int64.Type},
            {"IsCurrentMonth", type logical},
            {"IsCurrentYear", type logical}
        }
    )
in
    Typed

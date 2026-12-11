"""Local tests for pure helpers in create_time_intelligence_calc_group.py.

Run from the snippet folder or repo root:

    python3 -m py_compile dax/dynamic-time-intelligence-calculation-groups/create_time_intelligence_calc_group.py
    python3 dax/dynamic-time-intelligence-calculation-groups/test_create_time_intelligence_calc_group.py
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from create_time_intelligence_calc_group import (
    ITEM_NAMES,
    KEEP_BASE_FORMAT,
    TimeIntelConfig,
    YOY_PCT_FORMAT,
    build_item_specs,
    datesytd_call,
    expressions_equivalent,
    format_string_equivalent,
    format_string_for_item,
    item_expression,
    quote_dax_column,
    quote_dax_table,
    validate_config,
    validate_fiscal_year_end,
)


class QuoteTests(unittest.TestCase):
    def test_quote_table_and_column(self) -> None:
        self.assertEqual(quote_dax_table("Date"), "'Date'")
        self.assertEqual(quote_dax_column("Date", "Date"), "'Date'[Date]")
        self.assertEqual(quote_dax_table("O'Brien"), "'O''Brien'")
        self.assertEqual(quote_dax_column("Date", "Amt]X"), "'Date'[Amt]]X]")

    def test_empty_names_rejected(self) -> None:
        with self.assertRaises(ValueError):
            quote_dax_table("  ")
        with self.assertRaises(ValueError):
            quote_dax_column("Date", "")


class FiscalYearEndTests(unittest.TestCase):
    def test_none_and_empty_are_calendar(self) -> None:
        self.assertIsNone(validate_fiscal_year_end(None))
        self.assertIsNone(validate_fiscal_year_end("  "))

    def test_accepts_dash_and_slash(self) -> None:
        self.assertEqual(validate_fiscal_year_end("6-30"), "6-30")
        self.assertEqual(validate_fiscal_year_end("12/31"), "12/31")

    def test_rejects_invalid(self) -> None:
        with self.assertRaises(ValueError):
            validate_fiscal_year_end("June 30")
        with self.assertRaises(ValueError):
            validate_fiscal_year_end("2026-06-30")

    def test_datesytd_call(self) -> None:
        date_ref = "'Date'[Date]"
        self.assertEqual(datesytd_call(date_ref, None), "DATESYTD ( 'Date'[Date] )")
        self.assertEqual(
            datesytd_call(date_ref, "6-30"),
            'DATESYTD ( \'Date\'[Date], "6-30" )',
        )


class ItemExpressionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.kwargs = {"date_table": "Date", "date_column": "Date"}

    def test_known_items_only(self) -> None:
        with self.assertRaises(ValueError):
            item_expression("WTD", **self.kwargs)

    def test_current_clips_to_last_date_with_data(self) -> None:
        dax = item_expression("Current", **self.kwargs)
        self.assertIn("SELECTEDMEASURE ()", dax)
        self.assertIn("REMOVEFILTERS ( 'Date' )", dax)
        self.assertIn("KEEPFILTERS ( 'Date'[Date] <= LastDateWithData )", dax)
        self.assertNotIn("DATESYTD", dax)

    def test_mtd_qtd_ytd_use_native_functions(self) -> None:
        self.assertIn("DATESMTD ( 'Date'[Date] )", item_expression("MTD", **self.kwargs))
        self.assertIn("DATESQTD ( 'Date'[Date] )", item_expression("QTD", **self.kwargs))
        self.assertIn("DATESYTD ( 'Date'[Date] )", item_expression("YTD", **self.kwargs))
        self.assertIn("CALCULATETABLE", item_expression("YTD", **self.kwargs))

    def test_ytd_fiscal_year_end(self) -> None:
        dax = item_expression("YTD", fiscal_year_end="6-30", **self.kwargs)
        self.assertIn('DATESYTD ( \'Date\'[Date], "6-30" )', dax)

    def test_py_uses_sameperiodlastyear(self) -> None:
        dax = item_expression("PY", **self.kwargs)
        self.assertIn("SAMEPERIODLASTYEAR ( 'Date'[Date] )", dax)
        self.assertIn("CALCULATE", dax)

    def test_py_ytd_nests_datesytd_and_sameperiod(self) -> None:
        dax = item_expression("PY YTD", **self.kwargs)
        self.assertIn("DATESYTD ( SAMEPERIODLASTYEAR ( 'Date'[Date] ) )", dax)
        fiscal = item_expression("PY YTD", fiscal_year_end="6-30", **self.kwargs)
        self.assertIn(
            'DATESYTD ( SAMEPERIODLASTYEAR ( \'Date\'[Date] ), "6-30" )',
            fiscal,
        )

    def test_yoy_and_yoy_pct(self) -> None:
        yoy = item_expression("YoY", **self.kwargs)
        pct = item_expression("YoY %", **self.kwargs)
        self.assertIn("CurrentValue - PriorValue", yoy)
        self.assertNotIn("DIVIDE", yoy)
        self.assertIn("DIVIDE ( CurrentValue - PriorValue, PriorValue )", pct)
        self.assertIn("SAMEPERIODLASTYEAR", pct)

    def test_format_strings(self) -> None:
        for name in ITEM_NAMES:
            if name == "YoY %":
                self.assertEqual(format_string_for_item(name), f'"{YOY_PCT_FORMAT}"')
            else:
                self.assertEqual(format_string_for_item(name), KEEP_BASE_FORMAT)

    def test_specs_keep_canonical_ordinals(self) -> None:
        config = TimeIntelConfig(dataset="Sales", items=ITEM_NAMES, dry_run=True)
        specs = build_item_specs(config)
        self.assertEqual([spec.name for spec in specs], list(ITEM_NAMES))
        self.assertEqual([spec.ordinal for spec in specs], list(range(len(ITEM_NAMES))))
        yoy_pct = next(spec for spec in specs if spec.name == "YoY %")
        self.assertEqual(yoy_pct.format_string_expression, f'"{YOY_PCT_FORMAT}"')
        self.assertIn("DIVIDE", yoy_pct.expression)

    def test_subset_keeps_global_ordinals(self) -> None:
        config = TimeIntelConfig(
            dataset="Sales", items=("Current", "YTD", "YoY %"), dry_run=True
        )
        specs = build_item_specs(config)
        self.assertEqual([spec.ordinal for spec in specs], [0, 3, 7])


class ConfigAndEquivalenceTests(unittest.TestCase):
    def test_validate_config_rejects_empty_dataset(self) -> None:
        with self.assertRaises(ValueError):
            validate_config(TimeIntelConfig(dataset="  "))
        with self.assertRaises(ValueError):
            validate_config(TimeIntelConfig(dataset="Sales", precedence=-1))
        with self.assertRaises(ValueError):
            validate_config(TimeIntelConfig(dataset="Sales", items=("WTD",)))

    def test_validate_config_accepts_defaults(self) -> None:
        validate_config(TimeIntelConfig(dataset="Sales"))

    def test_expression_equivalence_ignores_whitespace(self) -> None:
        self.assertTrue(
            expressions_equivalent("CALCULATE(SELECTEDMEASURE())", "CALCULATE ( SELECTEDMEASURE () )")
        )
        self.assertFalse(expressions_equivalent("DATESYTD", "DATESMTD"))

    def test_format_string_equivalence(self) -> None:
        self.assertTrue(format_string_equivalent('"0.0 %"', "0.0 %"))
        self.assertTrue(
            format_string_equivalent(
                "SELECTEDMEASUREFORMATSTRING()",
                "SELECTEDMEASUREFORMATSTRING ()",
            )
        )
        self.assertFalse(format_string_equivalent('"0.0 %"', KEEP_BASE_FORMAT))


if __name__ == "__main__":
    unittest.main()

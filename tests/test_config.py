from __future__ import annotations

import os
import unittest
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch

from live.action_executor import ExecutionConfig
from live.config import Settings


class EntryGridConfigTests(unittest.TestCase):
    def settings(self, **overrides: str) -> Settings:
        env = {"TELEGRAM_API_ID": "123", "TELEGRAM_API_HASH": "test", **overrides}
        with patch.dict(os.environ, env, clear=True):
            return Settings.from_env()

    def test_missing_first_order_weight_defaults_to_twenty_five_percent(self):
        settings = self.settings()
        self.assertEqual(Decimal("25"), settings.entry_first_order_weight_pct)
        self.assertEqual(4, settings.entry_grid_points)

    def test_custom_decimal_weight_and_grid_count_are_read_from_environment(self):
        settings = self.settings(ENTRY_FIRST_ORDER_WEIGHT_PCT="37.5", ENTRY_GRID_POINTS="20")
        self.assertEqual(Decimal("37.5"), settings.entry_first_order_weight_pct)
        self.assertEqual(20, settings.entry_grid_points)

    def test_zero_and_full_weight_are_valid_explicit_settings(self):
        for value in ("0", "100"):
            with self.subTest(value=value):
                self.assertEqual(Decimal(value), self.settings(
                    ENTRY_FIRST_ORDER_WEIGHT_PCT=value,
                ).entry_first_order_weight_pct)

    def test_invalid_first_order_weights_are_rejected_before_startup(self):
        for value in ("", "abc", "-0.1", "100.1", "NaN", "sNaN", "Infinity", "-Infinity"):
            with self.subTest(value=value), self.assertRaisesRegex(
                ValueError, "ENTRY_FIRST_ORDER_WEIGHT_PCT",
            ):
                self.settings(ENTRY_FIRST_ORDER_WEIGHT_PCT=value)

    def test_execution_config_rejects_invalid_weights_and_grid_count(self):
        base = ExecutionConfig(False, Decimal("4"), 20, 4, "cross", 30, 604800)
        for value in (Decimal("-1"), Decimal("101"), Decimal("NaN"), Decimal("Infinity")):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "first_order_weight_pct"):
                replace(base, first_order_weight_pct=value)
        with self.assertRaisesRegex(ValueError, "grid_points"):
            replace(base, grid_points=0)


if __name__ == "__main__":
    unittest.main()

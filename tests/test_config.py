from __future__ import annotations
import os
import unittest
from decimal import Decimal
from dataclasses import replace
from unittest.mock import patch
from live.config import Settings
from live.action_executor import ExecutionConfig

class ConfigTests(unittest.TestCase):
    def settings(self, **values):
        with patch.dict(os.environ, {'TELEGRAM_API_ID':'123','TELEGRAM_API_HASH':'test',**values}, clear=True):
            return Settings.from_env()

    def test_removed_first_weight_does_not_affect_configuration(self):
        for value in ('25','abc','NaN','100'):
            self.assertFalse(hasattr(self.settings(ENTRY_FIRST_ORDER_WEIGHT_PCT=value), 'entry_first_order_weight_pct'))

    def test_exchange_grid_defaults_and_legacy_gate_override(self):
        s = self.settings(ENTRY_GRID_POINTS='20')
        self.assertEqual(20, s.entry_grid_points)
        self.assertEqual(95, s.okx_grid_points)
        self.assertFalse(s.okx_enabled)
        self.assertTrue(s.okx_demo)
        self.assertEqual(30, self.settings(ENTRY_GRID_POINTS='20',GATE_ENTRY_GRID_POINTS='30').entry_grid_points)

    def test_invalid_grid_and_reserve_rejected(self):
        for key,value in [('ENTRY_GRID_POINTS','0'),('OKX_ENTRY_GRID_POINTS','0'),('MARGIN_RESERVE_PCT','NaN'),
                          ('OKX_ORDER_HEADROOM','500'),('GATE_ORDER_HEADROOM','-1')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.settings(**{key:value})
        with self.assertRaises(ValueError):
            replace(ExecutionConfig(False,Decimal('3'),20,20,'cross',30,600),grid_points=0)

    def test_enabled_okx_requires_credentials_and_dedicated_live_account(self):
        with self.assertRaises(ValueError):
            self.settings(OKX_ENABLED='true')
        keys = dict(OKX_ENABLED='true',OKX_API_KEY='k',OKX_API_SECRET='s',OKX_PASSPHRASE='p')
        self.assertTrue(self.settings(**keys).okx_enabled)
        with self.assertRaises(ValueError):
            self.settings(**keys,OKX_LIVE_TRADING='true')
        self.assertTrue(self.settings(**keys,OKX_LIVE_TRADING='true',OKX_DEDICATED_ACCOUNT='true').okx_live_trading)

    def test_at_least_one_exchange_enabled(self):
        with self.assertRaises(ValueError):
            self.settings(GATE_ENABLED='false')

    def test_profit_transfer_defaults_opt_in_and_ratio_validation(self):
        s = self.settings()
        self.assertFalse(s.gate_profit_transfer_enabled)
        self.assertFalse(s.okx_profit_transfer_enabled)
        self.assertEqual(Decimal('50'), s.profit_transfer_pct)
        s = self.settings(GATE_PROFIT_TRANSFER_ENABLED='true', OKX_PROFIT_TRANSFER_ENABLED='true',
                          PROFIT_TRANSFER_PCT='40')
        self.assertTrue(s.gate_profit_transfer_enabled)
        self.assertTrue(s.okx_profit_transfer_enabled)
        self.assertEqual(Decimal('40'), s.profit_transfer_pct)
        for value in ('0', '-1', '100.1', 'NaN', 'Infinity', 'invalid'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.settings(PROFIT_TRANSFER_PCT=value)


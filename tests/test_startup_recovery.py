from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from live.action_executor import ActionExecutor, ExecutionConfig
from live.recovery import recover_startup_message
from live.state_store import StateStore
from live.trading_message_parser import parse_message
from tests.test_live_action_executor import FakeGate


RECOVERY_TEXT = r'''"비트코인 **롱 10배 🔼🔼**

1차매수 85.2\~86.5K 비중20%

2차매수 83.8\~84.9K 비중20%

3차매수 82.2\~83.6K 비중20%

4차매수 79.8\~81.0K 비중20%

5차매수 78.2\~79.6K 비중20%

익절가 대기

손절가 대기"'''


class StartupRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "recover_msg.txt"
        self.state = StateStore(Path(self.temp.name) / "state.json")
        self.gate = FakeGate()
        self.config = ExecutionConfig(True, Decimal("4"), 20, 4, "cross", 30, 604800)
        self.executor = ActionExecutor(self.gate, self.state, self.config)

    async def asyncTearDown(self):
        self.state.close()
        self.temp.cleanup()

    def write_message(self, text=RECOVERY_TEXT):
        self.path.write_text(text, encoding="utf-8")

    def channel_message(self, message_id=1475, text=None):
        if text is None:
            text = RECOVERY_TEXT.strip('"').replace("**", "").replace("\\~", "~")
        return SimpleNamespace(id=message_id, raw_text=text)

    async def test_channel_match_links_recovery_and_reply_exit_cleans_all_orders(self):
        load = AsyncMock(return_value=[self.channel_message(1474, "231승 4패"), self.channel_message()])
        self.write_message()
        with self.assertLogs("live.recovery", level="INFO") as logs:
            await recover_startup_message(self.path, self.executor, load_recent_messages=load)
        load.assert_awaited_once_with(30)
        self.assertTrue(any("matched channel signal=1475" in line for line in logs.output))
        self.assertFalse(self.path.exists())
        self.assertEqual(1475, self.state.active_signals()[0]["signal_id"])
        orders = self.state.open_orders(signal_id=1475, kinds=("ENTRY",))
        self.assertEqual(20, len(orders))
        self.gate.fill_order(orders[0]["gate_order_id"], 3)
        await self.executor.execute_many(parse_message(
            "비트 시장가 익절 ㄱㄱ", message_id=1476, reply_to_message_id=1475,
        ))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])

    async def test_old_twelve_execution_can_match_original_ten_in_channel(self):
        original = parse_message(self.channel_message(1466).raw_text, message_id=1466)[0]
        self.state.upsert_signal(replace(original, leverage=12), "old12", source_leverage=10,
                                 account_total="1000")
        self.write_message()
        load = AsyncMock(return_value=[self.channel_message(1466)])
        await recover_startup_message(self.path, self.executor, load_recent_messages=load)
        load.assert_awaited_once_with(30)
        self.assertFalse(self.path.exists())
        self.assertEqual(1466, self.state.active_signals()[0]["signal_id"])
        self.assertEqual(10, self.state.get_signal(1466)["leverage"])
        self.assertEqual([10], [v["leverage"] for n, v in self.gate.calls if n == "set_leverage"])

    async def test_positive_state_match_does_not_query_channel(self):
        self.state.upsert_signal(parse_message(self.channel_message().raw_text, message_id=1475)[0], "old")
        self.write_message()
        load = AsyncMock(side_effect=AssertionError("unnecessary history lookup"))
        await recover_startup_message(self.path, self.executor, load_recent_messages=load)
        load.assert_not_awaited()
        self.assertFalse(self.path.exists())
        self.assertEqual(1475, self.state.active_signals()[0]["signal_id"])

    async def test_negative_state_match_still_looks_for_real_channel_id(self):
        self.state.upsert_signal(parse_message(self.channel_message().raw_text, message_id=-123)[0], "old")
        self.state.set_signal_status(-123, "CLOSED")
        self.write_message()
        load = AsyncMock(return_value=[self.channel_message()])
        await recover_startup_message(self.path, self.executor, load_recent_messages=load)
        load.assert_awaited_once_with(30)
        self.assertFalse(self.path.exists())
        self.assertEqual(1475, self.state.active_signals()[0]["signal_id"])

    async def test_channel_match_uses_newest_identity_ignoring_weights_and_protection(self):
        text = self.channel_message().raw_text
        latest = text.replace("비중20%", "비중10%").replace("익절가 대기", "익절가 90000")
        load = AsyncMock(return_value=[self.channel_message(1475), self.channel_message(1480, latest)])
        self.write_message()
        await recover_startup_message(self.path, self.executor, load_recent_messages=load)
        self.assertFalse(self.path.exists())
        saved = self.state.active_signals()[0]
        self.assertEqual(1480, saved["signal_id"])
        # Execute the requested recovery file, not the historical message's weights/TP.
        self.assertEqual(["20", "25", "20", "20", "15"], [leg["weight_pct"] for leg in saved["entries"]])
        self.assertIsNone(saved["take_profit"])

    async def test_active_negative_recovery_rebinds_without_duplicate_orders_and_survives_restart(self):
        self.write_message()
        await recover_startup_message(self.path, self.executor)
        fallback = self.state.active_signals()[0]["signal_id"]
        orders = self.state.open_orders(signal_id=fallback, kinds=("ENTRY",))
        ids = {row["gate_order_id"] for row in orders}
        self.gate.fill_order(orders[0]["gate_order_id"], 3)
        self.gate.calls.clear()
        self.write_message()
        await recover_startup_message(self.path, self.executor,
                                      load_recent_messages=AsyncMock(return_value=[self.channel_message()]))
        self.assertFalse(self.path.exists())
        self.assertIsNone(self.state.get_signal(fallback))
        self.assertEqual(1475, self.state.active_signals()[0]["signal_id"])
        self.assertEqual(ids, {row["gate_order_id"] for row in self.state.entry_orders(1475)})
        self.assertEqual([], [v for n, v in self.gate.calls if n in {"create_futures_order", "cancel_futures_order", "set_leverage"}])
        restarted = ActionExecutor(self.gate, StateStore(self.state.path), self.config)
        await restarted.execute_many(parse_message("시장가 익절 ㄱㄱ", message_id=1476, reply_to_message_id=1475))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])

    async def test_rebinding_does_not_overwrite_an_active_channel_signal(self):
        text = self.channel_message().raw_text
        self.state.upsert_signal(parse_message(text, message_id=-123)[0], "fallback")
        # A legacy execution with a different leverage is not the state match,
        # but its active ownership must not be overwritten by a history match.
        original = parse_message(text, message_id=1475)[0]
        self.state.upsert_signal(replace(original, leverage=12), "active12")
        self.write_message()
        with self.assertLogs("live.recovery", level="ERROR"):
            await recover_startup_message(self.path, self.executor,
                                          load_recent_messages=AsyncMock(return_value=[self.channel_message()]))
        self.assertTrue(self.path.exists())
        self.assertEqual(12, self.state.get_signal(1475)["leverage"])
        self.assertIsNotNone(self.state.get_signal(-123))
        self.assertEqual([], self.gate.calls)

    async def test_rebinding_preserves_identity_while_amendment_or_exit_is_pending(self):
        original = parse_message(self.channel_message().raw_text, message_id=-123)[0]
        self.state.upsert_signal(original, "fallback")
        for kind in ("amendment", "exit"):
            with self.subTest(kind=kind):
                if kind == "amendment":
                    self.state.save_entry_amendment(-123, {"signal_id": -123})
                else:
                    self.state.save_market_exit("pending", {"targets": [
                        {"signal_id": -123, "signal_ids": [-123]},
                    ]})
                self.write_message()
                with self.assertLogs("live.recovery", level="ERROR"):
                    await recover_startup_message(self.path, self.executor,
                                                  load_recent_messages=AsyncMock(return_value=[self.channel_message()]))
                self.assertTrue(self.path.exists())
                self.assertIsNotNone(self.state.get_signal(-123))
                self.assertIsNone(self.state.get_signal(1475))
                self.assertEqual([], self.gate.calls)
                self.state.save_entry_amendment(-123, None)
                self.state.save_market_exit("pending", None)

    async def test_dry_run_channel_match_does_not_rebind_or_place_orders(self):
        original = parse_message(self.channel_message().raw_text, message_id=-123)[0]
        self.state.upsert_signal(original, "fallback")
        dry = ActionExecutor(self.gate, self.state, replace(self.config, live_trading=False))
        self.write_message()
        await recover_startup_message(self.path, dry,
                                      load_recent_messages=AsyncMock(return_value=[self.channel_message()]))
        self.assertTrue(self.path.exists())
        self.assertIsNotNone(self.state.get_signal(-123))
        self.assertIsNone(self.state.get_signal(1475))
        self.assertEqual([], self.gate.calls)

    async def test_channel_nonmatches_keep_negative_fallback_and_warn(self):
        text = self.channel_message().raw_text
        messages = [self.channel_message(1480, variant) for variant in (
            text.replace("10배", "12배"), text.replace("롱", "숏"),
            text.replace("86.5K", "86.6K"), "비트 시장가 익절 ㄱㄱ",
            "이더\n" + text, text.replace("비트코인", "이더리움"),
            text.replace("5차매수", "6차매수"),
        )]
        self.write_message()
        with self.assertLogs("live.recovery", level="WARNING") as logs:
            await recover_startup_message(self.path, self.executor,
                                          load_recent_messages=AsyncMock(return_value=messages))
        self.assertTrue(any("channel match absent" in line for line in logs.output))
        self.assertFalse(self.path.exists())
        self.assertLess(self.state.active_signals()[0]["signal_id"], 0)

    async def test_channel_lookup_failure_retains_file_without_placing_orders(self):
        self.write_message()
        with self.assertLogs("live.recovery", level="ERROR"):
            await recover_startup_message(self.path, self.executor,
                                          load_recent_messages=AsyncMock(side_effect=TimeoutError("lookup failed")))
        self.assertTrue(self.path.exists())
        self.assertEqual([], self.gate.calls)
        self.assertEqual([], self.state.active_signals())

    async def test_missing_file_does_not_parse_or_call_exchange(self):
        with patch("live.recovery.parse_message") as parser:
            await recover_startup_message(self.path, self.executor)
        parser.assert_not_called()
        self.assertEqual([], self.gate.calls)

    async def test_exact_pasted_message_places_grid_with_custom_weights_and_deletes_file(self):
        self.write_message()
        await recover_startup_message(self.path, self.executor)

        self.assertFalse(self.path.exists())
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(20, len(orders))
        self.assertTrue(all(order["symbol"] == "BTCUSDT" for order in orders))
        self.assertTrue(all(order["price"] > 0 and not order["reduce_only"] for order in orders))
        self.assertTrue(all(order["margin_mode"] == "cross" for order in orders))
        self.assertEqual([Decimal("85200"), Decimal("85633.3"), Decimal("86066.7"), Decimal("86500")],
                         [order["price"] for order in orders[:4]])
        self.assertEqual(Decimal("79600"), orders[-1]["price"])
        signal = self.state.active_signals()[0]
        self.assertLess(signal["signal_id"], 0)
        self.assertEqual(["20", "25", "20", "20", "15"],
                         [leg["weight_pct"] for leg in signal["entries"]])
        for index, weight in enumerate((20, 25, 20, 20, 15)):
            leg_orders = orders[index * 4:(index + 1) * 4]
            point_count = 4
            for order in leg_orders:
                expected = int(Decimal("960") * Decimal(weight) / 100 * 10 / point_count
                               / (order["price"] * Decimal("0.0001")))
                self.assertEqual(expected, order["size"])

        # No file remains to execute again on another startup.
        await recover_startup_message(self.path, self.executor)
        self.assertEqual(20, len([c for c in self.gate.calls if c[0] == "create_futures_order"]))

    async def test_recovery_uses_weighted_grid_and_keeps_original_telegram_signal(self):
        text = RECOVERY_TEXT.strip('"').replace("**", "").replace("\\~", "~")
        self.state.upsert_signal(parse_message(text, message_id=1245)[0], "old-plan")
        self.write_message()
        executor = ActionExecutor(self.gate, self.state, replace(
            self.config, grid_points=20, first_order_weight_pct=Decimal("25"),
        ))
        await recover_startup_message(self.path, executor)
        self.assertFalse(self.path.exists())
        self.assertEqual(1245, self.state.active_signals()[0]["signal_id"])
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(100, len(orders))
        self.assertEqual(Decimal("86500"), orders[19]["price"])
        self.assertEqual(55, orders[19]["size"])
        self.assertTrue(all(order["signal_id"] == 1245 for order in self.state.open_orders()))

    async def test_externally_closed_previous_signal_is_reconciled_before_recovery(self):
        text = RECOVERY_TEXT.strip('"').replace("**", "").replace("\\~", "~")
        previous = parse_message(text, message_id=1245)[0]
        self.state.upsert_signal(previous, "old-plan")
        self.write_message()
        await recover_startup_message(self.path, self.executor)
        self.assertEqual("ACTIVE", self.state.get_signal(1245)["status"])
        self.assertFalse(self.path.exists())
        self.assertEqual(20, len(self.state.open_orders(kinds=("ENTRY",))))
        self.assertTrue(all(order["signal_id"] == 1245 for order in self.state.open_orders()))
        # A subsequent reply to the original Telegram entry still cancels the
        # recovered grid instead of leaving those pending orders behind.
        self.gate.positions["BTCUSDT"]["size"] = "126"
        await self.executor.execute_many(parse_message(
            "비트 시장가익절", message_id=1247, reply_to_message_id=1245
        ))
        self.assertEqual(20, len([c for c in self.gate.calls if c[0] == "cancel_futures_order"]))
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])

    async def test_recovery_reuses_already_closed_matching_signal_id(self):
        text = RECOVERY_TEXT.strip('"').replace("**", "").replace("\\~", "~")
        previous = parse_message(text, message_id=1245)[0]
        self.state.upsert_signal(previous, "old-plan")
        self.state.set_symbol_signals_status("BTCUSDT", "CLOSED")
        self.write_message()
        await recover_startup_message(self.path, self.executor)
        self.assertEqual(1245, self.state.active_signals()[0]["signal_id"])
        self.assertFalse(self.path.exists())

    async def test_explicit_recovery_can_restore_just_terminated_signal(self):
        text = RECOVERY_TEXT.strip('"').replace("**", "").replace("\\~", "~")
        await self.executor.execute_many(parse_message(text, message_id=1245))
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=1246))
        self.assertEqual("CLOSED", self.state.get_signal(1245)["status"])
        self.assertTrue(self.state.get_signal(1245)["entry_edit_disabled"])
        self.write_message()
        await recover_startup_message(self.path, self.executor)
        self.assertFalse(self.path.exists())
        self.assertEqual("ACTIVE", self.state.get_signal(1245)["status"])
        self.assertFalse(self.state.get_signal(1245).get("entry_edit_disabled", False))
        self.assertEqual(20, len(self.state.open_orders(signal_id=1245, kinds=("ENTRY",))))

    async def test_dry_run_only_previews_without_consuming_file_or_poisoning_state(self):
        self.write_message()
        dry_executor = ActionExecutor(self.gate, self.state, replace(self.config, live_trading=False))
        with self.assertLogs("live.recovery", level="INFO") as logs:
            await recover_startup_message(self.path, dry_executor)
        self.assertTrue(any("parsed_actions=" in line for line in logs.output))
        self.assertTrue(self.path.exists())
        self.assertEqual([], self.state.active_signals())
        self.assertEqual([], self.gate.calls)
        await recover_startup_message(self.path, self.executor)
        self.assertFalse(self.path.exists())

    async def test_failed_execution_keeps_file_and_does_not_retry_in_same_call(self):
        self.write_message()
        self.gate.create_futures_order = AsyncMock(side_effect=RuntimeError("exchange failure"))
        with self.assertLogs("live.recovery", level="ERROR"):
            await recover_startup_message(self.path, self.executor)
        self.assertTrue(self.path.exists())
        self.gate.create_futures_order.assert_awaited_once()

    async def test_open_position_rejects_recovery_and_retains_file(self):
        self.write_message()
        self.gate.positions["BTCUSDT"]["size"] = "126"
        with self.assertLogs("live.recovery", level="ERROR"):
            await recover_startup_message(self.path, self.executor)
        self.assertTrue(self.path.exists())
        self.assertEqual([], self.gate.calls)

    async def test_excluded_keywords_bypass_parser_in_recovery(self):
        for word in ("이더", "조쿠", "좆쿠"):
            self.write_message(f"{word}\n{RECOVERY_TEXT}")
            with patch("live.recovery.parse_message") as parser, self.assertLogs(
                "live.recovery", level="WARNING"
            ):
                await recover_startup_message(self.path, self.executor)
            parser.assert_not_called()
            self.assertTrue(self.path.exists())
        self.assertEqual([], self.gate.calls)

    async def test_eth_entry_recovery_is_skipped_and_keeps_file(self):
        self.write_message("이더리움 롱 10배\n1차매수 1900~2000 비중20%")
        with self.assertLogs("live.recovery", level="WARNING"):
            await recover_startup_message(self.path, self.executor)
        self.assertTrue(self.path.exists())
        self.assertEqual([], self.state.active_signals())
        self.assertEqual([], self.gate.calls)

    async def test_malformed_entry_cannot_execute_accidental_close(self):
        self.gate.positions["BTCUSDT"]["size"] = "126"
        for text in ("", "비트 시장가익절",
                     "ETH USDT -롱 10배\n1차 2695~2725 10%\n익절가 대기"):
            self.write_message(text)
            with self.assertLogs("live.recovery", level="WARNING"):
                await recover_startup_message(self.path, self.executor)
            self.assertTrue(self.path.exists())
        self.assertEqual([], self.gate.calls)

    async def test_deletion_failure_does_not_replace_existing_orders_on_restart(self):
        self.write_message()
        with patch.object(Path, "unlink", side_effect=PermissionError("cannot delete")), self.assertLogs(
            "live.recovery", level="ERROR"
        ):
            await recover_startup_message(self.path, self.executor)
        self.assertTrue(self.path.exists())
        signal_id = self.state.active_signals()[0]["signal_id"]
        # Load persisted state and simulate a restart outside the recent-action window.
        reloaded = StateStore(self.state.path)
        restarted = ActionExecutor(self.gate, reloaded, self.config)
        with patch.object(reloaded, "is_recent_action", return_value=False):
            await recover_startup_message(self.path, restarted)
        self.assertFalse(self.path.exists())
        self.assertEqual(signal_id, reloaded.active_signals()[0]["signal_id"])
        self.assertEqual(20, len([c for c in self.gate.calls if c[0] == "create_futures_order"]))
        self.assertEqual([], [c for c in self.gate.calls if c[0] == "cancel_futures_order"])

    async def test_main_checks_once_before_listener_and_does_not_poll_later_file(self):
        import live.__main__ as entrypoint

        settings = SimpleNamespace(
            log_level="INFO", gate_live_trading=True, telegram_chat_id=-1003858255303,
            margin_reserve_pct=Decimal("4"), max_leverage=20, gate_margin_mode="cross",
            state_file=self.state.path, gate_api_key="test", gate_api_secret="test",
            gate_host="https://example.invalid", gate_settle="usdt", entry_grid_points=4,
            entry_first_order_weight_pct=Decimal("40"),
            duplicate_action_window_seconds=30, trigger_expiration_seconds=604800,
            telegram_api_id=123, telegram_api_hash="test", telegram_session=self.path.parent / "session",
        )
        self.write_message()
        self.gate.close = AsyncMock()

        async def listen():
            self.assertFalse(self.path.exists())
            self.assertEqual(20, len(self.state.open_orders(kinds=("ENTRY",))))
            self.write_message("created while listener is running")

        runner = SimpleNamespace(run=AsyncMock(side_effect=listen), close=AsyncMock(),
                                 recent_messages=AsyncMock(return_value=[]))
        with patch.object(entrypoint.Settings, "from_env", return_value=settings), patch.object(
            entrypoint, "PROJECT_ROOT", self.path.parent
        ), patch.object(entrypoint, "StateStore", return_value=self.state), patch.object(
            entrypoint, "GateIOClient", return_value=self.gate
        ), patch.object(entrypoint, "ActionExecutor", return_value=self.executor
        ) as executor_constructor, patch.object(
            entrypoint, "TelegramTradingRunner", return_value=runner
        ), patch.object(entrypoint, "log_startup_account", new=AsyncMock()), patch.object(
            entrypoint.logging, "basicConfig"
        ), patch.object(
            entrypoint, "recover_startup_message", wraps=recover_startup_message
        ) as recovery:
            await entrypoint.async_main()
        self.assertEqual(Decimal("40"), executor_constructor.call_args.args[2].first_order_weight_pct)
        recovery.assert_awaited_once_with(self.path, self.executor,
                                         load_recent_messages=runner.recent_messages)
        runner.recent_messages.assert_awaited_once_with(30)
        self.assertEqual("created while listener is running", self.path.read_text(encoding="utf-8"))
        runner.run.assert_awaited_once()
        runner.close.assert_awaited_once()
        self.gate.close.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()

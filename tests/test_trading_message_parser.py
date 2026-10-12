from __future__ import annotations

import json
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from live.trading_message_parser import (
    ActionType,
    PriceMode,
    Side,
    TargetKind,
    parse_message,
    parse_record,
)


DATA_FILE = Path(__file__).resolve().parents[1] / "data" / "trading_room" / "messages.jsonl"


def load_messages() -> dict[int, dict]:
    with DATA_FILE.open(encoding="utf-8") as source:
        return {record["id"]: record for line in source if (record := json.loads(line))}


MESSAGES = load_messages()

BTC_ENTRY_IDS = (
    27, 41, 96, 148, 163, 191, 202, 215, 233, 247, 280, 299, 333, 354,
    357, 364, 376, 408, 462, 477, 481, 500, 507, 513, 530, 544, 549, 554,
    559, 566, 576, 589, 612, 625, 640, 655, 660, 668, 674, 688, 703, 707,
    718, 732, 744, 754, 759, 765, 775, 789, 794, 804, 814, 829, 833, 837,
    846, 857, 868, 873, 877, 882, 889, 896, 902, 914, 918, 924, 935, 947,
    956, 962, 973, 993, 996, 999, 1005, 1046, 1055, 1060, 1063, 1068,
    1081, 1096, 1105, 1126, 1132, 1150, 1155, 1171, 1179, 1183, 1192,
    1199, 1204, 1210,
)
ETH_ENTRY_IDS = (
    16, 26, 40, 77, 95, 114, 136, 164, 204, 216, 225, 232, 244, 278,
    298, 308, 321, 327, 370, 409, 478, 483, 499, 514, 532, 543, 550, 555,
    560, 567, 577, 592, 599, 602, 613, 624, 635, 642, 654, 661, 669, 675,
    687, 702, 708, 717, 733, 743, 755, 758, 766, 776, 788, 795, 805, 989,
    1193,
)


def actions_for(message_id: int):
    if message_id not in MESSAGES:
        raise AssertionError(f"real Telegram fixture is missing message id {message_id}")
    return parse_record(MESSAGES[message_id])


class EntryMessageTests(unittest.TestCase):
    def test_real_btc_and_eth_entries_are_parsed(self):
        self.assertEqual(96, len(BTC_ENTRY_IDS))
        self.assertEqual(57, len(ETH_ENTRY_IDS))

        for message_id in BTC_ENTRY_IDS:
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(1, len(actions))
                action = actions[0]
                self.assertEqual(ActionType.UPSERT_ENTRY_PLAN, action.type)
                self.assertEqual(("BTCUSDT",), action.symbols)
                self.assertEqual(10, action.leverage)
                self.assertGreater(len(action.entries), 0)

        for message_id in ETH_ENTRY_IDS:
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(1, len(actions))
                self.assertEqual(ActionType.UPSERT_ENTRY_PLAN, actions[0].type)
                self.assertEqual(("ETHUSDT",), actions[0].symbols)
                self.assertEqual(10, actions[0].leverage)
                self.assertGreater(len(actions[0].entries), 0)

    def test_real_eth_short_entry_is_parsed(self):
        action = actions_for(16)[0]
        self.assertEqual(("ETHUSDT",), action.symbols)
        self.assertEqual(Side.SHORT, action.side)
        self.assertEqual(Decimal("2323"), action.entries[0].low)
        self.assertEqual(Decimal("2345"), action.entries[0].high)

    def test_real_btc_k_prices_and_take_profit(self):
        action = actions_for(41)[0]
        self.assertEqual(Side.SHORT, action.side)
        self.assertEqual(Decimal("77800"), action.entries[0].low)
        self.assertEqual(Decimal("78500"), action.entries[0].high)
        self.assertEqual(Decimal("77700"), action.take_profit)
        self.assertIsNone(action.stop_loss)

    def test_real_entries_with_fixed_tp_and_sl(self):
        btc = actions_for(481)[0]
        self.assertEqual(Decimal("67300"), btc.take_profit)
        self.assertEqual(Decimal("65000"), btc.stop_loss)
        eth = actions_for(483)[0]
        self.assertEqual(Decimal("1821"), eth.take_profit)
        self.assertEqual(Decimal("1750"), eth.stop_loss)


class CloseMessageTests(unittest.TestCase):
    def test_market_stop_command_closes_all_btc(self):
        for text in (
            "비트 시장가 손절 ㄱㄱㄱ", "비트 시장가손절ㄱㄱㄱ",
            "비트코인 시장가로 전량 손절 ㄱㄱ!!!",
        ):
            with self.subTest(text=text):
                actions = parse_message(text, message_id=3002)
                self.assertEqual(1, len(actions))
                action = actions[0]
                self.assertEqual(ActionType.CLOSE_MARKET, action.type)
                self.assertEqual(("BTCUSDT",), action.symbols)
                self.assertEqual(TargetKind.SYMBOLS, action.target)
                self.assertEqual(Decimal("1"), action.fraction)
                self.assertEqual("STOP_LOSS", action.reason)

    def test_market_stop_reply_targets_the_referenced_signal(self):
        action = parse_message(
            "비트 시장가 손절 ㄱㄱㄱ", message_id=3002, reply_to_message_id=2000,
        )[0]
        self.assertEqual(ActionType.CLOSE_MARKET, action.type)
        self.assertEqual(TargetKind.SIGNAL, action.target)
        self.assertEqual(2000, action.signal_id)
        self.assertEqual(("BTCUSDT",), action.symbols)

    def test_market_stop_reports_and_future_plans_do_not_close(self):
        for text in (
            "비트 시장가 손절 예정", "비트 시장가 손절했음",
            "비트 시장가 손절 ㄱㄱㄱ 할 수도 있음", "비트 시장가 손절가 대기",
        ):
            with self.subTest(text=text):
                self.assertEqual(ActionType.NOOP, parse_message(text)[0].type)

    def test_market_stop_for_unsupported_assets_requires_review(self):
        for text in ("솔라나 시장가 손절 ㄱㄱㄱ", "SOL 시장가 손절 ㄱㄱㄱ"):
            with self.subTest(text=text):
                action = parse_message(text)[0]
                self.assertEqual(ActionType.REVIEW_REQUIRED, action.type)
                self.assertEqual("UNSUPPORTED_SYMBOL", action.reason)

    def test_message_1229_partial_close_and_breakeven(self):
        actions = parse_record({"id": 1229, "text": "비트 반익반본 ㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱ"})
        self.assertEqual(
            [ActionType.CLOSE_MARKET, ActionType.SET_STOP],
            [action.type for action in actions],
        )
        self.assertEqual(Decimal("0.5"), actions[0].fraction)
        self.assertEqual(PriceMode.BREAKEVEN, actions[1].price_mode)
        for action in actions:
            self.assertEqual(("BTCUSDT",), action.symbols)
            self.assertEqual(TargetKind.SYMBOLS, action.target)
            self.assertEqual(1229, action.source_message_id)

    def test_real_full_close_messages(self):
        cases = {
            20: (("ETHUSDT",), Decimal("1"), 19),
            29: (("BTCUSDT", "ETHUSDT"), Decimal("1"), None),
            70: (("ETHUSDT",), Decimal("1"), None),
            72: ((), Decimal("1"), None),
            79: ((), Decimal("1"), None),
            110: (("BTCUSDT", "ETHUSDT"), Decimal("1"), None),
            211: ((), Decimal("1"), None),
            228: ((), Decimal("1"), None),
            347: ((), Decimal("1"), None),
            396: ((), Decimal("1"), None),
            443: (("BTCUSDT", "ETHUSDT"), Decimal("1"), None),
            450: ((), Decimal("1"), None),
            496: ((), Decimal("1"), None),
            563: ((), Decimal("1"), None),
            637: ((), Decimal("1"), 635),
            682: ((), Decimal("1"), None),
            713: ((), Decimal("1"), None),
            745: ((), Decimal("1"), None),
            747: (("BTCUSDT", "ETHUSDT"), Decimal("1"), None),
            791: ((), Decimal("1"), None),
            809: ((), Decimal("1"), None),
            817: ((), Decimal("1"), 814),
            830: ((), Decimal("1"), 829),
            834: ((), Decimal("1"), 833),
            1040: (("BTCUSDT",), Decimal("1"), 1005),
            1041: ((), Decimal("1"), None),
            1123: (("BTCUSDT",), Decimal("1"), 1105),
            1208: (("BTCUSDT",), Decimal("1"), 1204),
        }
        for message_id, (symbols, fraction, signal_id) in cases.items():
            with self.subTest(message_id=message_id):
                action = actions_for(message_id)[0]
                self.assertEqual(ActionType.CLOSE_MARKET, action.type)
                self.assertEqual(symbols, action.symbols)
                self.assertEqual(fraction, action.fraction)
                self.assertEqual(signal_id, action.signal_id)

    def test_real_partial_close_messages(self):
        cases = {
            64: ((), Decimal("0.5")),
            295: ((), Decimal("0.25")),
            307: (("BTCUSDT", "ETHUSDT"), Decimal("0.5")),
            1038: (("BTCUSDT",), Decimal("0.5")),
        }
        for message_id, (symbols, fraction) in cases.items():
            with self.subTest(message_id=message_id):
                action = actions_for(message_id)[0]
                self.assertEqual(ActionType.CLOSE_MARKET, action.type)
                self.assertEqual(symbols, action.symbols)
                self.assertEqual(fraction, action.fraction)

    def test_real_partial_close_and_breakeven_messages(self):
        cases = {
            133: ((), Decimal("0.5")),
            210: (("BTCUSDT", "ETHUSDT"), Decimal("0.7")),
            219: ((), Decimal("0.5")),
            237: (("BTCUSDT", "ETHUSDT"), Decimal("0.5")),
            479: (("BTCUSDT", "ETHUSDT"), Decimal("0.5")),
            502: ((), Decimal("0.5")),
            535: ((), Decimal("0.5")),
            556: ((), Decimal("0.5")),
            585: ((), Decimal("0.5")),
            1076: (("BTCUSDT",), Decimal("0.5")),
        }
        for message_id, (symbols, fraction) in cases.items():
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(
                    [ActionType.CLOSE_MARKET, ActionType.SET_STOP],
                    [action.type for action in actions],
                )
                self.assertEqual(fraction, actions[0].fraction)
                self.assertEqual(symbols, actions[0].symbols)
                self.assertEqual(PriceMode.BREAKEVEN, actions[1].price_mode)
                self.assertEqual(symbols, actions[1].symbols)


class StopAndTakeProfitTests(unittest.TestCase):
    def test_real_fixed_stop_messages(self):
        cases = {
            342: [("ETHUSDT", Decimal("2087"))],
            392: [("BTCUSDT", Decimal("69999"))],
            908: [(None, Decimal("79900"))],
        }
        for message_id, expected in cases.items():
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(ActionType.SET_STOP, actions[0].type)
                actual = [
                    (action.symbols[0] if action.symbols else None, action.price)
                    for action in actions
                ]
                self.assertEqual(expected, actual)

        self.assertEqual(
            [("BTCUSDT", Decimal("76000")), ("ETHUSDT", Decimal("2263"))],
            [(action.symbols[0], action.price) for action in actions_for(185)],
        )

    def test_real_breakeven_only_message(self):
        action = actions_for(294)[0]
        self.assertEqual(ActionType.SET_STOP, action.type)
        self.assertEqual(PriceMode.BREAKEVEN, action.price_mode)
        self.assertEqual(TargetKind.ALL_ACTIVE, action.target)

    def test_real_take_profit_messages(self):
        cases = {
            196: ((), Decimal("77800")),
            345: (("ETHUSDT",), Decimal("2143")),
            510: ((), Decimal("60200")),
            1122: (("BTCUSDT",), Decimal("85800")),
        }
        for message_id, (symbols, price) in cases.items():
            with self.subTest(message_id=message_id):
                action = actions_for(message_id)[0]
                self.assertEqual(ActionType.SET_TAKE_PROFIT, action.type)
                self.assertEqual(symbols, action.symbols)
                self.assertEqual(price, action.price)

        self.assertEqual(
            [("BTCUSDT", Decimal("77700")), ("ETHUSDT", Decimal("2368"))],
            [(action.symbols[0], action.price) for action in actions_for(67)],
        )


class CancelAndControlMessageTests(unittest.TestCase):
    def test_real_cancel_messages(self):
        cases = {
            151: (("BTCUSDT",), 148, None),
            1196: ((), 1193, None),
            1197: ((), 1192, None),
            1198: ((), None, Side.LONG),
        }
        for message_id, (symbols, signal_id, side) in cases.items():
            with self.subTest(message_id=message_id):
                action = actions_for(message_id)[0]
                self.assertEqual(ActionType.CANCEL_ENTRY_PLAN, action.type)
                self.assertEqual(symbols, action.symbols)
                self.assertEqual(signal_id, action.signal_id)
                self.assertEqual(side, action.side)

    def test_real_trade_status_and_edit_notices_are_noop(self):
        for message_id in (
            3, 58, 98, 315, 424, 426, 494, 495, 626, 909, 943, 976,
            1219,
        ):
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(1, len(actions))
                self.assertEqual(ActionType.NOOP, actions[0].type)

    def test_real_unsupported_asset_trades_require_review(self):
        for message_id in (964, 1159):
            with self.subTest(message_id=message_id):
                actions = actions_for(message_id)
                self.assertEqual(1, len(actions))
                self.assertEqual(ActionType.REVIEW_REQUIRED, actions[0].type)

    def test_excluded_real_messages_produce_no_actions(self):
        for message_id in (1074, 1104, 1112, 1127, 1139, 1141, 1158, 1161, 1169, 1207):
            with self.subTest(message_id=message_id):
                self.assertEqual((), actions_for(message_id))

    def test_eth_and_mixed_asset_commands_are_parsed(self):
        for text in ("이더 시장가익절", "이더 시장가 손절 ㄱㄱㄱ"):
            with self.subTest(text=text):
                action = parse_message(text, message_id=3000)[0]
                self.assertEqual(ActionType.CLOSE_MARKET, action.type)
                self.assertEqual(("ETHUSDT",), action.symbols)
                self.assertEqual(Decimal("1"), action.fraction)
        actions = parse_message("비트 이더 반익반본", message_id=3001)
        self.assertEqual([ActionType.CLOSE_MARKET, ActionType.SET_STOP],
                         [action.type for action in actions])
        self.assertEqual(("BTCUSDT", "ETHUSDT"), actions[0].symbols)
        self.assertEqual(Decimal("0.5"), actions[0].fraction)

    def test_excluded_keyword_bypasses_trading_parser_for_all_message_types(self):
        for word in ("조쿠", "좆쿠"):
            for text in (
                f"{word} 비트 시장가익절",
                f"{word}\nETH USDT -롱 10배\n1차 2695~2725 10%\n익절가 대기",
                f"{MESSAGES[41]['text']}\n{word}",
            ):
                with self.subTest(text=text), patch(
                    "live.trading_message_parser.normalize_text"
                ) as normalize:
                    self.assertEqual((), parse_message(text, message_id=1246))
                    normalize.assert_not_called()


if __name__ == "__main__":
    unittest.main()

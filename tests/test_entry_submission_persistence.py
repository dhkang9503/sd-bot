from __future__ import annotations

import copy
import os
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.entry_amendment import EntryAmender
from live.entry_submission import EntrySubmission
from live.state_store import StateStore
from live.trading_message_parser import Side, parse_message
from tests.test_live_action_executor import FakeGate


class EntrySubmissionPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.json"
        self.case_count = 0
        self.config = ExecutionConfig(True, Decimal("3"), 20, 4, "cross", 30, 600)
        self.action = parse_message(
            "비트코인 롱 10배\n1차매수 80000~81000 비중20%", message_id=1491,
        )[0]

    async def asyncTearDown(self):
        self.temp.cleanup()

    def seed(self, *, amendment=False, points=1, side=Side.LONG):
        self.case_count += 1
        self.path = Path(self.temp.name) / f"state-{self.case_count}.json"
        state, gate = StateStore(self.path), FakeGate()
        executor = ActionExecutor(gate, state, self.config)
        state.upsert_signal(replace(self.action, side=side), "plan", account_total="1000")
        outputs = [{
            "local_id": f"sd1491l1g{index}test", "phase": "planned",
            "step": 1, "grid_index": index, "price": str(80000 + index * 100),
            "size": 10 if side is Side.LONG else -10,
            "take_profit": None, "stop_loss": None,
        } for index in range(points)]
        journal = {"signal_id": 1491, "symbol": "BTCUSDT", "revision_hash": "plan"}
        if amendment:
            journal.update(had_fills=False, steps=[{"step": 1, "outputs": outputs}])
            state.save_entry_amendment(1491, journal)
        else:
            journal["outputs"] = outputs
            state.save_entry_submission(1491, journal)
        return executor, gate, journal, outputs

    def journal(self, state, amendment):
        journals = state.entry_amendments() if amendment else state.entry_submissions()
        return journals[str(1491)]

    def outputs(self, journal, amendment):
        return journal["steps"][0]["outputs"] if amendment else journal["outputs"]

    async def accepted(self, executor, gate, journal, output, *, amendment, filled=0):
        output["phase"] = "submitting"
        save = executor.state.save_entry_amendment if amendment else executor.state.save_entry_submission
        save(1491, journal)
        snapshot = await gate.create_futures_order(
            symbol="BTCUSDT", size=output["size"], price=Decimal(output["price"]),
            tif="gtc", text="t-" + output["local_id"], reduce_only=False, close=False,
        )
        if filled:
            gate.fill_order(snapshot["id"], filled)
            snapshot = await gate.get_futures_order(snapshot["id"])
        return snapshot

    async def bind(self, executor, journal, output, snapshot, amendment):
        binder = EntryAmender(executor) if amendment else EntrySubmission(executor)
        await binder.bind(journal, output, snapshot)

    async def test_initial_grid_has_two_durable_writes_per_order_and_keeps_pre_post_intents(self):
        executor, gate, journal, outputs = self.seed(points=4)
        create = gate.create_futures_order
        sent = []

        async def checked_create(**kwargs):
            durable = StateStore(self.path)
            pending = durable.entry_submissions()[str(1491)]["outputs"]
            index = len(sent)
            self.assertEqual("submitting", pending[index]["phase"])
            self.assertTrue(all(row["phase"] == "acknowledged" for row in pending[:index]))
            for row in pending[:index]:
                self.assertTrue(durable.get_order(row["local_id"])["fill_known"])
            sent.append(kwargs["text"])
            return await create(**kwargs)

        gate.create_futures_order = checked_create
        with patch("live.state_store.os.fsync", wraps=os.fsync) as sync:
            self.assertEqual(4, await EntrySubmission(executor).resume(1491))
        # Two commits per point plus one final journal removal, not four per point.
        self.assertEqual(2 * 4 + 1, sync.call_count)
        reloaded = StateStore(self.path)
        self.assertEqual(4, len(reloaded.entry_orders(1491)))
        self.assertEqual({}, reloaded.entry_submissions())
        self.assertEqual(4, len(set(sent)))

    async def test_ack_commits_identity_fill_and_progress_together_once(self):
        for amendment in (False, True):
            for side in (Side.LONG, Side.SHORT):
                for filled in (0, 4, 10):
                    with self.subTest(amendment=amendment, side=side, filled=filled):
                        executor, gate, journal, outputs = self.seed(amendment=amendment, side=side)
                        snapshot = await self.accepted(
                            executor, gate, journal, outputs[0], amendment=amendment, filled=filled,
                        )
                        with patch("live.state_store.os.fsync", wraps=os.fsync) as sync:
                            await self.bind(executor, journal, outputs[0], snapshot, amendment)
                        self.assertEqual(1, sync.call_count)
                        durable = StateStore(self.path)
                        saved = self.journal(durable, amendment)
                        row = durable.get_order(outputs[0]["local_id"])
                        self.assertEqual(snapshot["id"], row["gate_order_id"])
                        self.assertEqual(filled, row["filled_quantity"])
                        self.assertEqual(10 - filled, row["remaining_quantity"])
                        self.assertEqual(side is Side.LONG, row["size"] > 0)
                        self.assertEqual("acknowledged", self.outputs(saved, amendment)[0]["phase"])
                        if amendment:
                            self.assertEqual(bool(filled), saved["had_fills"])
                            self.assertEqual(snapshot["id"], self.outputs(saved, amendment)[0]["gate_order_id"])

    async def test_invalid_fill_ack_cannot_persist_partial_order_or_advance_progress(self):
        for amendment in (False, True):
            with self.subTest(amendment=amendment):
                executor, gate, journal, outputs = self.seed(amendment=amendment)
                snapshot = await self.accepted(executor, gate, journal, outputs[0], amendment=amendment)
                before = self.path.read_bytes()
                snapshot["left"] = "11"  # More remaining than the requested quantity.
                with patch("live.state_store.os.fsync", wraps=os.fsync) as sync:
                    with self.assertRaises(ExecutionRejected):
                        await self.bind(executor, journal, outputs[0], snapshot, amendment)
                self.assertEqual(0, sync.call_count)
                self.assertEqual(before, self.path.read_bytes())
                self.assertIsNone(executor.state.get_order(outputs[0]["local_id"]))
                self.assertEqual("submitting", outputs[0]["phase"])
                self.assertEqual("submitting", self.outputs(self.journal(executor.state, amendment), amendment)[0]["phase"])

    async def test_ack_write_failure_retains_uncertain_intent_and_recovers_without_reposting(self):
        for amendment in (False, True):
            with self.subTest(amendment=amendment):
                executor, gate, journal, outputs = self.seed(amendment=amendment)
                snapshot = await self.accepted(
                    executor, gate, journal, outputs[0], amendment=amendment, filled=4,
                )
                before = self.path.read_bytes()
                before_journal = copy.deepcopy(journal)
                with patch("live.state_store.os.replace", side_effect=OSError("disk write failed")):
                    with self.assertRaisesRegex(OSError, "disk write failed"):
                        await self.bind(executor, journal, outputs[0], snapshot, amendment)
                self.assertEqual(before, self.path.read_bytes())
                self.assertEqual(before_journal, journal)
                self.assertEqual(before_journal, self.journal(executor.state, amendment))
                self.assertIsNone(executor.state.get_order(outputs[0]["local_id"]))
                self.assertEqual(0, executor.state._batch_depth)
                self.assertFalse(list(self.path.parent.glob(".*.tmp")))

                restarted = ActionExecutor(gate, StateStore(self.path), self.config)
                if amendment:
                    pending = self.journal(restarted.state, amendment)
                    await EntryAmender(restarted).submit(pending, self.outputs(pending, amendment)[0])
                    self.assertTrue(self.journal(StateStore(self.path), amendment)["had_fills"])
                else:
                    await restarted.resume_entry_submissions()
                    self.assertEqual({}, restarted.state.entry_submissions())
                self.assertEqual(1, len([c for n, c in gate.calls if n == "create_futures_order"]))
                saved = StateStore(self.path).get_order(outputs[0]["local_id"])
                self.assertEqual(snapshot["id"], saved["gate_order_id"])
                self.assertEqual(4, saved["filled_quantity"])

    async def test_durable_ack_is_not_reposted_after_restart(self):
        for amendment in (False, True):
            with self.subTest(amendment=amendment):
                executor, gate, journal, outputs = self.seed(amendment=amendment)
                snapshot = await self.accepted(executor, gate, journal, outputs[0], amendment=amendment)
                await self.bind(executor, journal, outputs[0], snapshot, amendment)
                restarted = ActionExecutor(gate, StateStore(self.path), self.config)
                if amendment:
                    pending = self.journal(restarted.state, amendment)
                    await EntryAmender(restarted).submit(pending, self.outputs(pending, amendment)[0])
                else:
                    await restarted.resume_entry_submissions()
                self.assertEqual(1, len([c for n, c in gate.calls if n == "create_futures_order"]))


if __name__ == "__main__":
    unittest.main()

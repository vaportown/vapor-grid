"""Exercise the example with synthetic workers and the packaged Grid executable."""

import json
import os
from pathlib import Path
from queue import Queue
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from dispatch import Schedule, Unavailable, Worker, dispatch, grid_json

GRID = str(Path(sys.argv.pop(1)).resolve())
SCRIPT = ROOT / "examples" / "dispatch.py"


def inventory():
    return {
        "revision": "a" * 40,
        "context": "fixture",
        "cases": [{"id": f"case-{i}", "ms": 100} for i in range(16)],
    }


def assign(plan, now):
    proposed = plan.propose(now)
    for slot, k in proposed:
        plan.start(slot, k, now)
    return proposed


class Dispatch(unittest.TestCase):
    def setUp(self):
        self.work = inventory()
        matrix = subprocess.check_output(
            [GRID, "matrix", "8"], input=json.dumps(self.work), text=True
        )
        self.parts = {p["shard"]: p for p in json.loads(matrix)["include"]}

    def report(self, k):
        part = self.parts[k]
        return {
            "revision": part["revision"],
            "plan": part["plan"],
            "shard": k,
            "cases": [{"id": name, "status": "passed"} for name in part["cases"]],
        }

    def test_forced_placements_keep_slot_order_and_shard_priority_without_another_matrix(self):
        costs = [
            {name: k if k % 2 == slot else None
             for k, part in self.parts.items() for name in part["cases"]}
            for slot in range(2)
        ]
        plan = Schedule(GRID, self.work, 8, [Worker(None, case_ms=row) for row in costs])
        plan.arriving.clear()
        plan.idle.update([0, 1])
        with patch("dispatch.grid_json", side_effect=AssertionError("unexpected placement matrix")):
            for k in (8, 6, 4, 2):
                self.assertEqual(assign(plan, 0), [(0, k), (1, k - 1)])
                for slot in (0, 1):
                    shard = k - slot
                    plan.finish(slot, self.report(shard), 2 * shard)
        self.assertFalse(plan.pending)

    def test_one_remaining_shard_keeps_the_earliest_finish_and_breaks_ties_by_slot(self):
        # A free worker takes 240 ms. The other takes 200 ms after preparation.
        plan = Schedule(GRID, self.work, 8, [Worker(None, ready_ms=40), Worker(None, overhead_ms=40)])
        plan.arriving.remove(1)
        plan.idle.add(1)
        plan.pending = {8: plan.pending[8]}
        with patch("dispatch.grid_json", side_effect=AssertionError("unexpected placement matrix")):
            self.assertEqual(plan.propose(0), [])
            plan.ready_at[0] = 41
            self.assertEqual(plan.propose(0), [(1, 8)])
            plan.ready_at[0] = 39
            self.assertEqual(plan.propose(0), [])

    def test_a_single_shared_shard_among_pinned_work_keeps_the_full_matrix(self):
        fixed = Worker(None)
        extra = Worker(None, case_ms={c["id"]: 10 if c["id"] in self.parts[1]["cases"] else None
                                      for c in self.work["cases"]})
        plan = Schedule(GRID, self.work, 8, [fixed, extra])
        plan.arriving.clear()
        plan.idle.update([0, 1])
        with patch("dispatch.grid_json", wraps=grid_json) as run:
            self.assertEqual(plan.propose(0), [(0, 2), (1, 1)])
        run.assert_called_once()
        self.assertEqual(len(run.call_args.args[2]["cases"]), 8)

    def test_late_worker_takes_more_work_while_a_sibling_is_busy(self):
        busy, released = threading.Event(), threading.Event()
        slow, fast = [], []

        def hold(k):
            slow.append(k)
            busy.set()
            self.assertTrue(released.wait(10))
            return self.report(k)

        def take(k):
            fast.append(k)
            if len(fast) == 5:
                released.set()
            return self.report(k)

        def join(serve):
            self.assertTrue(busy.wait(10))
            serve(take)

        workers = [Worker(lambda serve: serve(hold)), Worker(join, ready_ms=250)]
        result = dispatch(GRID, self.work, 8, workers)
        self.assertGreater(len(fast), len(slow))
        self.assertCountEqual(slow + fast, self.parts.keys())
        self.assertEqual(result["receipts"], [self.report(i) for i in sorted(self.parts)])

    def test_replans_only_unstarted_shards_with_per_worker_costs(self):
        favored = set(self.parts[2]["cases"])
        costs = {c["id"]: 1 if c["id"] in favored else 5000 for c in self.work["cases"]}
        plan = Schedule(GRID, self.work, 8, [Worker(None), Worker(None, case_ms=costs)])
        plan.arriving.clear()
        plan.idle.update([0, 1])
        assigned = dict(assign(plan, 0))
        self.assertEqual(assigned[1], 2)
        plan.finish(1, self.report(2), 3)
        self.assertNotIn(assigned[0], plan.pending)
        self.assertNotIn(2, plan.pending)
        self.assertEqual(assign(plan, 4), [])
        self.assertIn(0, plan.running)
        self.assertEqual(plan.next_change(4), 200)
        self.assertEqual(assign(plan, 200)[0][0], 1)
        self.assertIn(0, plan.running)

    def test_shared_and_platform_specific_shards(self):
        def slot(exclude):
            times = {c["id"]: 50 for c in self.work["cases"]}
            # One unsupported case rules out the entire shard.
            for k in exclude:
                times[self.parts[k]["cases"][0]] = None
            taken = []

            def execute(k):
                self.assertNotIn(k, exclude)
                taken.append(k)
                return self.report(k)

            return Worker(lambda serve: serve(execute), case_ms=times), taken

        mac, left = slot({2, 4})
        linux, right = slot({1, 3})
        unused = Worker(
            lambda _: self.fail("ineligible slot connected"),
            case_ms={c["id"]: None for c in self.work["cases"]},
        )
        result = dispatch(GRID, self.work, 8, [mac, linux, unused])
        self.assertTrue({1, 3}.issubset(left))
        self.assertTrue({2, 4}.issubset(right))
        self.assertCountEqual(left + right, self.parts)
        self.assertEqual(result["receipts"], [self.report(i) for i in sorted(self.parts)])

    def test_incompatible_cases_in_one_shard_stop_before_connecting(self):
        def forbidden(serve):
            self.fail("unexpected connection")

        a, b = self.parts[1]["cases"]
        workers = [
            Worker(forbidden, case_ms={
                c["id"]: None if c["id"] == omit else 100 for c in self.work["cases"]
            }) for omit in (a, b)
        ]
        with self.assertRaisesRegex(ValueError, "shard 1"):
            dispatch(GRID, self.work, 8, workers)

        # One shard per case separates the two tests without changing the inventory.
        count = len(self.work["cases"])
        parts = grid_json(GRID, ["matrix", str(count)], self.work)["include"]
        self.parts = {p["shard"]: p for p in parts}

        def split(times):
            def execute(k):
                name, = self.parts[k]["cases"]
                self.assertIsNotNone(times[name])
                return self.report(k)

            return Worker(lambda serve: serve(execute), case_ms=times)

        result = dispatch(GRID, self.work, count, [split(w.case_ms) for w in workers])
        self.assertEqual(len(result["receipts"]), count)

    def test_group_by_support_with_more_tests_than_shards(self):
        work = dict(self.work, cases=[{"id": f"t{k:02}", "ms": 70} for k in range(96)])
        before = json.loads(json.dumps(work))
        assigned = [[], []]

        def worker(i):
            costs = {
                case["id"]: None if k // 8 % 3 == i else 70
                for k, case in enumerate(work["cases"])
            }

            def execute(k):
                for name in self.parts[k]["cases"]:
                    self.assertIsNotNone(costs[name])
                    assigned[i].append(name)
                return self.report(k)

            return Worker(lambda serve: serve(execute), case_ms=costs)

        workers = [worker(0), worker(1)]
        with self.assertRaisesRegex(ValueError, "no worker"):
            dispatch(GRID, work, 8, workers)
        self.assertEqual(assigned, [[], []])
        plan = Schedule(GRID, work, 8, workers, group_by_support=True)
        native = grid_json(GRID, ["matrix", "8"], plan.work)["include"]
        self.parts = {p["shard"]: p for p in native}
        self.assertEqual(len(self.parts), 8)
        for part in native:
            self.assertEqual(len({int(k[1:]) // 8 % 3 for k in part["cases"]}), 1)
        result = plan.run()
        self.assertEqual(work, before)
        self.assertEqual(result["work"]["context"], work["context"])
        self.assertEqual(result["work"]["revision"], work["revision"])
        self.assertCountEqual(assigned[0] + assigned[1], [c["id"] for c in work["cases"]])
        self.assertEqual(result["receipts"], [self.report(i) for i in sorted(self.parts)])
        with self.assertRaisesRegex(ValueError, "used"):
            plan.run()
        self.assertEqual(sum(map(len, assigned)), 96)

    def test_group_portable_cases_by_their_worker_times(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcd"])
        workers = [
            Worker(None, case_ms={"a": 5, "b": 5, "c": 500, "d": 500}),
            Worker(None, case_ms={"a": 500, "b": 500, "c": 5, "d": 5}),
        ]

        def first_wave(group):
            plan = Schedule(GRID, work, 2, workers, group_by_support=group)
            plan.idle, plan.arriving = plan.arriving, set()
            proposed = plan.propose(0)
            self.assertEqual(len(proposed), 2)
            return {slot: plan.costs[slot][k] for slot, k in proposed}

        self.assertEqual(first_wave(False), {0: 505, 1: 505})
        self.assertEqual(first_wave(True), {0: 10, 1: 10})
        self.assertNotIn("workers", work)

        # An optional timing comparison must not invalidate an inventory
        # that fits. Interruption must stop before any worker can connect.
        with patch("dispatch.INVENTORY_LIMIT", 1):
            plan = Schedule(GRID, work, 2, workers, group_by_support=True)
            self.assertEqual(plan.work, work)
        with patch("dispatch.forecast", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                Schedule(GRID, work, 2, workers, group_by_support=True)
        self.assertEqual(first_wave(True), {0: 10, 1: 10})

        # With enough startup or dispatch cost, one slot can take everything.
        # On a tie keep the input and its original receipt plan.
        for delay in (dict(ready_ms=2000), dict(overhead_ms=2000)):
            other = Worker(None, case_ms=workers[1].case_ms, **delay)
            plan = Schedule(GRID, work, 2, [workers[0], other], group_by_support=True)
            self.assertEqual(plan.work, work)

    def test_keep_the_original_if_the_gain_cannot_cover_an_extra_start(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcd"])
        for delay in (dict(ready_ms=200), dict(overhead_ms=200)):
            workers = [Worker(None), Worker(None, **delay)]
            plan = Schedule(GRID, work, 2, workers, group_by_support=True)
            # A three-to-one split saves 100 ms if each estimate holds.
            self.assertEqual(plan.work, work)

    def test_a_late_worker_can_take_the_shard_it_runs_faster(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcd"])
        workers = [
            Worker(None, ready_ms=20, case_ms={"a": 5, "b": 5, "c": 500, "d": 500}),
            Worker(None, ready_ms=20, case_ms={"a": 500, "b": 500, "c": 5, "d": 5}),
        ]
        plan = Schedule(GRID, work, 2, workers, group_by_support=True)
        plan.arriving.remove(0)
        plan.idle.add(0)
        first, = assign(plan, 20)
        self.assertEqual(plan.costs[0][first[1]], 10)
        plan.arriving.remove(1)
        plan.idle.add(1)
        second, = assign(plan, 23)
        self.assertEqual(plan.costs[1][second[1]], 10)
        self.assertFalse(plan.pending)

    def test_an_overdue_slot_can_change_the_match_for_a_ready_worker(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcdef"])

        def worker(ready, left, middle, right):
            row = dict(zip("abcdef", [left, left, middle, middle, right, right]))
            return Worker(None, ready_ms=ready, case_ms=row)

        plan = Schedule(GRID, work, 3, [
            worker(0, 5, 60, 16), worker(3, 60, 5, 60), worker(5, 60, 15, 5),
        ], group_by_support=True)
        for now, slot in ((0, 0), (5, 2), (7, 1)):
            plan.arriving.remove(slot)
            plan.idle.add(slot)
            (chosen, k), = assign(plan, now)
            self.assertEqual(chosen, slot)
            self.assertEqual(plan.costs[slot][k], 10)

    def test_a_standby_that_stays_closed_does_not_price_the_split(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcdef"])
        workers = [
            Worker(None, case_ms={k: 10 if k in fast else 500 for k in "abcdef"})
            for fast in ("abc", "def")
        ]
        workers.append(Worker(None, ready_ms=60_000))
        plan = Schedule(GRID, work, 3, workers, group_by_support=True)
        self.assertNotEqual(plan.work, work)
        plan.unopened, plan.arriving = plan.arriving, set()
        self.assertEqual({slot for slot, _ in plan.propose(0)}, {0, 1})

    def test_a_faster_grouping_keeps_every_backup_for_each_shard(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abcdx"])
        declined = []

        def decline(serve):
            declined.append(True)
            raise Unavailable()

        workers = [
            Worker(lambda serve: serve(self.report),
                   case_ms={"a": 5, "b": 5, "c": 500, "d": 500, "x": 10}),
            Worker(decline, case_ms={"a": 500, "b": 500, "c": 5, "d": 5, "x": None}),
        ]
        plan = Schedule(GRID, work, 3, workers, group_by_support=True)
        self.parts = plan.pending.copy()
        expected = {("a", "b"): {0, 1}, ("c", "d"): {0, 1}, ("x",): {0}}
        self.assertEqual({
            tuple(sorted(part["cases"])): plan.eligible[k] for k, part in self.parts.items()
        }, expected)
        result = plan.run()
        self.assertEqual(declined, [True])
        self.assertEqual(result["receipts"], [self.report(i) for i in sorted(self.parts)])

    def test_expand_only_for_a_faster_partition_within_the_cap(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abx"])
        workers = [
            Worker(lambda serve: serve(self.report), case_ms={"a": 5, "b": 500, "x": 5}),
            Worker(lambda serve: serve(self.report), case_ms={"a": 500, "b": 5, "x": None}),
        ]

        def prepare(limit, slots=workers):
            return Schedule(GRID, work, 2, slots, group_by_support=True, max_shards=limit)

        fixed = Schedule(GRID, work, 2, workers, group_by_support=True)
        self.assertEqual(fixed.count, 2)
        self.assertEqual(max(min(row[k] for row in fixed.costs if k in row) for k in fixed.pending), 505)
        self.assertEqual(prepare(2).work, fixed.work)
        for limit, demand in ((3, False), (64, True)):
            plan = prepare(limit)
            self.assertEqual(plan.count, 3)
            self.assertEqual(len(plan.work["workers"]), 3)
            self.parts = plan.pending.copy()
            self.assertEqual({tuple(part["cases"]): plan.eligible[k] for k, part in self.parts.items()},
                             {("a",): {0, 1}, ("b",): {0, 1}, ("x",): {0}})
            result = plan.run(on_demand=demand)
            self.assertEqual(result["receipts"], [self.report(i) for i in sorted(self.parts)])
            self.assertEqual(work["context"], result["work"]["context"])
        self.assertNotIn("workers", work)

        # Both the starting split and the optional worker matrix fit.
        # Leave the starting count in place if the wider split alone is too large.
        wider = prepare(3)
        matrix = json.dumps({"include": list(wider.pending.values())}, separators=(",", ":")).encode()
        inventory = json.dumps(wider.work, separators=(",", ":")).encode()
        for name, length in (("MATRIX_LIMIT", len(matrix)), ("INVENTORY_LIMIT", len(inventory))):
            with patch("dispatch." + name, length - 1):
                plan = prepare(64)
                self.assertEqual((plan.count, plan.work), (2, fixed.work))
        with patch("dispatch.forecast", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                prepare(3)

        # At 250 ms per shard the projected saving is 245 ms. Keep two.
        costly = [Worker(None, overhead_ms=250, case_ms=w.case_ms) for w in workers]
        self.assertEqual(prepare(3, costly).work, fixed.work)
        self.assertEqual(prepare(64, [Worker(None)] * 2).count, 2)

    def test_an_extra_split_must_cover_the_cost_of_reaching_a_required_worker(self):
        # Only the first worker can take x. Its 40 ms overhead plus the
        # allowance for a second start already exceeds the 45 ms baseline.
        workers = [
            Worker(None, overhead_ms=40, case_ms={"a": 5, "b": 5, "x": 5}),
            Worker(None, case_ms={"a": 5, "b": 5, "x": None}),
        ]
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abx"])
        with patch("dispatch.grid_json", wraps=grid_json) as run:
            plan = Schedule(GRID, work, 2, workers, group_by_support=True, max_shards=8)
        self.assertEqual(plan.count, 2)
        # Starting matrix, its restricted groups, and the time to run them.
        self.assertEqual(run.call_count, 3)
        self.assertEqual(len(run.call_args.args[2]["cases"]), 2)

    def test_more_positions_do_not_drop_a_backup_or_repeat_a_failed_assignment(self):
        work = dict(self.work, cases=[{"id": k, "ms": 100} for k in "abx"])
        received = []

        def decline(serve):
            raise Unavailable()

        def execute(k):
            received.append(k)
            if len(received) == 2:
                raise ConnectionError("lost receipt")
            return self.report(k)

        workers = [
            Worker(lambda serve: serve(execute), case_ms={"a": 5, "b": 500, "x": 5}),
            Worker(decline, case_ms={"a": 500, "b": 5, "x": None}),
        ]
        plan = Schedule(GRID, work, 2, workers, group_by_support=True, max_shards=4)
        self.assertEqual(plan.count, 3)
        self.parts = plan.pending.copy()
        with self.assertRaisesRegex(ConnectionError, "lost receipt"):
            plan.run()
        self.assertEqual(len(set(received)), 2)
        self.assertEqual(len(received), 2)
        self.assertEqual(len(plan.pending), 1)

    def test_a_shard_cap_requires_grouping_and_valid_bounds_before_planning(self):
        with patch("dispatch.grid_json", side_effect=AssertionError("unexpected matrix")):
            for limit in (0, 1, 65, 2.0, "3", True):
                with self.assertRaisesRegex(ValueError, "max_shards"):
                    Schedule(GRID, self.work, 2, [Worker(None)], group_by_support=True, max_shards=limit)
            with self.assertRaisesRegex(ValueError, "max_shards"):
                Schedule(GRID, self.work, 2, [Worker(None)], max_shards=8)

    def test_optional_worker_matrix_leaves_room_for_longer_elapsed_times(self):
        # The original matrix fits exactly. A worker-specific matrix with
        # the same names needs more digits for each estimated duration.
        names = [f"t{i:04d}" + "x" * 111 for i in range(4096)]
        work = dict(self.work, cases=[{"id": k, "ms": 1} for k in names])

        def output_size():
            raw = subprocess.check_output([GRID, "matrix", "8"], input=json.dumps(work).encode())
            return len(raw.strip())

        limit = 480 * 1024
        padding = limit - output_size()
        self.assertIn(padding, range(len(names) + 1))
        for case in work["cases"][:padding]:
            case["id"] += "z"
        self.assertEqual(output_size(), limit)
        workers = [
            Worker(None, case_ms={
                c["id"]: 1000 if i % 8 == j else 5000 for i, c in enumerate(work["cases"])
            }) for j in range(8)
        ]
        plan = Schedule(GRID, work, 8, workers, group_by_support=True)
        self.assertEqual(plan.work, work)
        self.assertEqual(len(plan.pending), 8)

    def test_fewer_positions_than_support_sets(self):
        work = dict(self.work, cases=[
            {"id": "left", "ms": 1}, {"id": "right", "ms": 1}, {"id": "both", "ms": 10},
        ])
        workers = [
            Worker(None, case_ms={"left": 20, "right": None, "both": 10}),
            Worker(None, case_ms={"left": None, "right": 30, "both": 100}),
        ]
        plan = Schedule(GRID, work, 2, workers, group_by_support=True)
        self.assertEqual(len(plan.pending), 2)
        self.assertTrue(all(plan.eligible.values()))
        self.assertNotIn("workers", work)
        for k, part in plan.pending.items():
            self.assertNotEqual({"left", "right"} & set(part["cases"]), {"left", "right"})
            for slot in plan.eligible[k]:
                expected = sum(workers[slot].case_ms[c] for c in part["cases"])
                self.assertEqual(plan.costs[slot][k], expected)
        for original in (plan.work, dict(work, workers=[])):
            with self.assertRaisesRegex(ValueError, "fixed worker"):
                Schedule(GRID, original, 2, workers, group_by_support=True)

    def test_free_position_keeps_a_second_destination_after_a_decline(self):
        # The first split gives the three shared tests to the fastest worker.
        # Splitting the two long left-only tests would leave all three shared
        # tests in one shard that neither remaining worker can take.
        work = dict(self.work, cases=[
            {"id": "left-1", "ms": 100}, {"id": "left-2", "ms": 100},
            {"id": "right", "ms": 200}, {"id": "left-fast", "ms": 10},
            {"id": "right-fast", "ms": 10}, {"id": "common", "ms": 1},
        ])
        assigned = []
        declined = threading.Event()

        def fast(serve):
            declined.set()
            raise Unavailable()

        def worker(side):
            times = {c["id"]: c["ms"] if c["id"].startswith(side) or c["id"] == "common"
                     else None for c in work["cases"]}

            def execute(k):
                for name in self.parts[k]["cases"]:
                    self.assertIsNotNone(times[name])
                    assigned.append(name)
                return self.report(k)

            return Worker(lambda serve: serve(execute), case_ms=times)

        fastest = {c["id"]: 1 if c["ms"] <= 10 else None for c in work["cases"]}
        workers = [Worker(fast, case_ms=fastest), worker("left"), worker("right")]
        plan = Schedule(GRID, work, 4, workers, group_by_support=True)
        self.parts = dict(plan.pending)
        self.assertEqual(len(self.parts), 4)
        report = plan.run()
        self.assertTrue(declined.is_set())
        self.assertCountEqual(assigned, [c["id"] for c in work["cases"]])
        self.assertEqual(len(report["receipts"]), 4)

    def test_more_support_sets_than_live_shards(self):
        work = dict(self.work, cases=[
            {"id": f"item-{mask}", "ms": 100} for mask in range(1, 128)
        ])
        # All 127 nonempty subsets of seven workers. An eighth supports none.
        workers = [
            Worker(None, case_ms={
                f"item-{mask}": 10 + i if mask & (1 << i) else None for mask in range(1, 128)
            }) for i in range(8)
        ]
        for count in (8, 64):
            plan = Schedule(GRID, work, count, workers, group_by_support=True)
            self.assertNotIn(7, plan.arriving)
            seen = []
            for k, part in plan.pending.items():
                common = 127
                for name in part["cases"]:
                    common &= int(name.split("-")[1])
                    seen.append(name)
                self.assertTrue(common)
                self.assertEqual(plan.eligible[k], {i for i in range(7) if common & (1 << i)})
            self.assertCountEqual(seen, [case["id"] for case in work["cases"]])

    def test_grouping_cannot_admit_an_unsupported_test(self):
        def unexpected(serve):
            self.fail("unexpected connection")

        rejected = {case["id"]: 1 for case in self.work["cases"]}
        rejected["case-4"] = None
        with self.assertRaisesRegex(ValueError, "case-4"):
            Schedule(GRID, self.work, 8, [Worker(unexpected, case_ms=rejected)],
                     group_by_support=True)
        with self.assertRaises(ValueError):
            Schedule(GRID, self.work, 8, [Worker(unexpected)], group_by_support="no")
        plan = Schedule(GRID, self.work, 8, [Worker(unexpected)], group_by_support=True)
        self.assertEqual(plan.work, self.work)
        self.assertEqual(plan.pending, self.parts)

    def test_overdue_worker_keeps_exclusive_work_and_releases_shared_work(self):
        allowed = set(self.parts[1]["cases"])
        limited = Worker(None, case_ms={
            c["id"]: 10 if c["id"] in allowed else None for c in self.work["cases"]
        })
        plan = Schedule(GRID, self.work, 8, [limited, Worker(None, ready_ms=10)])
        plan.arriving.remove(0)
        plan.idle.add(0)
        self.assertEqual(assign(plan, 50), [(0, 1)])
        plan.finish(0, self.report(1), 50)
        self.assertEqual(assign(plan, 100), [])
        plan.arriving.remove(1)
        plan.idle.add(1)
        self.assertEqual(assign(plan, 200)[0][0], 1)
        self.assertEqual(assign(plan, 5000), [])
        self.assertEqual(len(plan.pending), 6)

    def test_only_eligible_worker_runs_its_exclusive_case_before_retiring(self):
        work = dict(self.work, cases=[{"id": "shared", "ms": 1000}, {"id": "mac", "ms": 10}])
        parts = grid_json(GRID, ["matrix", "2"], work)["include"]
        self.parts = {p["shard"]: p for p in parts}
        started = threading.Event()
        taken = []

        def first(k):
            taken.append(("first", self.parts[k]["cases"]))
            started.set()
            return self.report(k)

        def second(k):
            taken.append(("second", self.parts[k]["cases"]))
            return self.report(k)

        def join(serve):
            self.assertTrue(started.wait(10))
            serve(second)

        # The second slot is late, so it has no current timing estimate.
        # It can take shared work once it connects.
        workers = [
            Worker(lambda serve: serve(first), available=lambda: False),
            Worker(join, case_ms={"shared": 1000, "mac": None}),
        ]
        result = dispatch(GRID, work, 2, workers)
        self.assertEqual(taken, [("first", ["mac"]), ("second", ["shared"])])
        self.assertEqual(len(result["receipts"]), 2)

    def test_losing_the_only_eligible_worker_does_not_relax_constraints(self):
        shared = set(self.parts[1]["cases"])
        for decline in (False, True):
            with self.subTest(decline=decline):
                taken = []

                def one(k):
                    taken.append(k)
                    return self.report(k)

                def join(serve):
                    if decline:
                        raise Unavailable()
                    serve(one)

                def limited(k):
                    self.assertEqual(k, 1)
                    return self.report(k)

                other = Worker(lambda serve: serve(limited), case_ms={
                    c["id"]: 1 if c["id"] in shared else None for c in self.work["cases"]
                })
                with self.assertRaisesRegex(ValueError, "no available workers"):
                    dispatch(GRID, self.work, 8, [Worker(join, available=lambda: False), other])
                self.assertEqual(len(taken), int(not decline))

    def test_a_late_connection_cannot_block_a_ready_slot(self):
        costs = {c["id"]: 1 for c in self.work["cases"]}
        plan = Schedule(GRID, self.work, 8, [Worker(None), Worker(None, ready_ms=10, case_ms=costs)])
        plan.arriving.remove(0)
        plan.idle.add(0)
        self.assertEqual(assign(plan, 0), [])
        self.assertTrue(assign(plan, 50))
        self.assertIn(1, plan.arriving)
        self.assertIsNone(plan.next_change(50))

    def test_idle_slot_wakes_without_a_worker_message(self):
        first = threading.Event()
        costs = {c["id"]: 1 for c in self.work["cases"]}

        def late(serve):
            self.assertTrue(first.wait(5))
            serve(self.report)

        def local(k):
            first.set()
            return self.report(k)

        result = dispatch(GRID, self.work, 8, [
            Worker(lambda serve: serve(local)), Worker(late, ready_ms=50, case_ms=costs)
        ])
        self.assertEqual(len(result["receipts"]), 8)

    def test_broken_adapter_cannot_report_success(self):
        def reconnect(serve):
            serve(self.report)
            serve(self.report)

        def swallow(serve):
            try:
                serve(lambda k: 1 / 0)
            except ZeroDivisionError:
                return

        for connect in (lambda serve: None, reconnect, swallow):
            with self.assertRaisesRegex(ValueError, "worker"):
                dispatch(GRID, self.work, 8, [Worker(connect)])

    def test_release_a_busy_worker_between_assignments(self):
        taken = []
        released = threading.Event()

        def once(k):
            taken.append(k)
            return self.report(k)

        def replacement(serve):
            self.assertTrue(released.wait(10))
            serve(self.report)

        def done():
            released.set()
            return False

        limited = Worker(lambda serve: serve(once), available=done)
        result = dispatch(GRID, self.work, 8, [limited, Worker(replacement)])
        self.assertEqual(len(taken), 1)
        self.assertEqual(len(result["receipts"]), 8)
        with self.assertRaisesRegex(ValueError, "no available workers"):
            dispatch(GRID, self.work, 8, [limited])
        self.assertEqual(len(taken), 2)
        with self.assertRaisesRegex(ValueError, "availability"):
            dispatch(GRID, self.work, 8, [Worker(limited.connect, available=lambda: "no")])

    def test_decline_before_start(self):
        def decline(serve):
            raise Unavailable()

        available = Worker(lambda serve: serve(self.report))
        result = dispatch(GRID, self.work, 8, [available, Worker(decline)])
        self.assertEqual(len(result["receipts"]), 8)
        with self.assertRaisesRegex(ValueError, "no available"):
            dispatch(GRID, self.work, 8, [Worker(decline)])

    def test_caller_changes_during_the_first_matrix_do_not_change_the_plan(self):
        check_output = subprocess.check_output
        for change in ("inventory", "durations"):
            with self.subTest(change=change):
                work = inventory()
                times = {c["id"]: 50 for c in work["cases"]}
                row = None if change == "inventory" else times
                worker = Worker(lambda serve: serve(self.report), case_ms=row)

                def modify_caller(cmd, *, input):
                    # Interrupt after the first request has its own bytes.
                    self.assertEqual(json.loads(input), inventory())
                    if change == "inventory":
                        work["cases"].append({"id": "different", "ms": 50})
                    else:
                        times["case-0"] = None
                    return check_output(cmd, input=input)

                with patch("dispatch.subprocess.check_output", modify_caller):
                    plan = Schedule(GRID, work, 8, [worker], group_by_support=True)
                self.assertEqual(plan.work, inventory())
                self.assertEqual(plan.pending, self.parts)
                self.assertEqual(plan.run()["work"], inventory())

    def test_inventory_is_fixed_and_only_one_run_can_start(self):
        attempted = []

        def execute(k):
            attempted.append(k)
            with self.assertRaisesRegex(ValueError, "used"):
                plan.run()
            return self.report(k)

        workers = [Worker(lambda serve: serve(execute))]
        plan = Schedule(GRID, self.work, 8, workers, group_by_support=True)
        self.work["cases"].clear()
        plan.work["cases"][0]["id"] = "different"
        self.assertEqual(plan.work, inventory())
        self.assertEqual(plan.run()["work"], inventory())
        self.assertCountEqual(attempted, self.parts)

    def test_manually_started_schedule_cannot_open_connections(self):
        def forbidden(serve):
            self.fail("unexpected connection")

        plan = Schedule(GRID, self.work, 8, [Worker(forbidden)])
        plan.arriving.remove(0)
        plan.idle.add(0)
        self.assertEqual(len(assign(plan, 0)), 1)
        # Do not wait for a reply from a slot owned by another driver.
        with self.assertRaisesRegex(ValueError, "used"), patch(
            "dispatch._run", side_effect=AssertionError("accepted a partial schedule")
        ):
            plan.run()

    def test_lost_reply_never_replays_a_launch(self):
        for error in (Unavailable, EOFError, KeyboardInterrupt):
            with self.subTest(error=error):
                seen = []

                def lose(k):
                    seen.append(k)
                    raise error()

                plan = Schedule(GRID, self.work, 8, [Worker(lambda serve: serve(lose))])
                with self.assertRaises(error):
                    plan.run()
                with self.assertRaisesRegex(ValueError, "used"):
                    plan.run()
                self.assertEqual(len(seen), 1)

    def test_stop_before_handing_out_a_plan_that_raced_a_failure(self):
        for error in (EOFError, ValueError):
            with self.subTest(error=error):
                running = threading.Event()
                planning = threading.Event()
                reported = threading.Event()
                started = []

                class Traced(Queue):
                    def put(self, value):
                        super().put(value)
                        if isinstance(value, tuple) and value[0] in ("finish", "error"):
                            reported.set()

                place = Schedule._placements

                def plan(*args):
                    if running.is_set():
                        planning.set()
                        self.assertTrue(reported.wait(10))
                    return place(*args)

                def fail(k):
                    started.append(k)
                    running.set()
                    self.assertTrue(planning.wait(10))
                    if error is EOFError:
                        raise EOFError()
                    return dict(self.report(k), plan="unrelated")

                def join(serve):
                    self.assertTrue(running.wait(10))
                    serve(started.append)

                workers = [Worker(lambda serve: serve(fail)), Worker(join)]
                with patch.object(Schedule, "_placements", plan), patch("dispatch.Queue", Traced):
                    with self.assertRaises(error):
                        dispatch(GRID, self.work, 8, workers)
                self.assertEqual(len(started), 1)

    def test_an_assignment_waiting_in_an_inbox_stops_on_failure(self):
        waiting = threading.Event()
        failed = threading.Event()
        lock = threading.Lock()
        assigned = []
        started = []

        class Delayed(Queue):
            def get(self, *args, **kwargs):
                value = super().get(*args, **kwargs)
                if isinstance(value, dict):
                    with lock:
                        assigned.append(value["shard"])
                        second = len(assigned) == 2
                    if second:
                        waiting.set()
                        if not failed.wait(10):
                            raise AssertionError("no failure reported")
                return value

            def put(self, value):
                super().put(value)
                if isinstance(value, tuple) and value[0] == "error":
                    failed.set()

        def fail(k):
            started.append(k)
            self.assertTrue(waiting.wait(10))
            raise EOFError()

        with patch("dispatch.Queue", Delayed), self.assertRaises(EOFError):
            dispatch(GRID, self.work, 8, [Worker(lambda serve: serve(fail))] * 2)
        self.assertEqual(len(assigned), 2)
        self.assertEqual(started, assigned[:1])

    def test_speed_samples_exclude_planning_and_admission(self):
        ms = 0
        samples = []
        finish = Schedule.finish

        def timed(slot_plan, slot, receipt, took):
            samples.append(took)
            finish(slot_plan, slot, receipt, took)

        def execute(k):
            nonlocal ms
            ms += 83
            return self.report(k)

        def available():
            nonlocal ms
            ms += 400
            return True

        place = Schedule._placements

        def slow_plan(*args):
            nonlocal ms
            ms += 500
            return place(*args)

        worker = Worker(lambda serve: serve(execute), available=available)
        with patch("dispatch.time") as clock, patch.object(Schedule, "finish", timed):
            clock.monotonic_ns.side_effect = lambda: ms * 1_000_000
            with patch.object(Schedule, "_placements", slow_plan):
                dispatch(GRID, self.work, 8, [worker])
        self.assertEqual(samples, [83] * 8)

    def test_prepare_only_workers_with_a_share(self):
        for on_demand in (False, True):
            with self.subTest(on_demand=on_demand):
                opened = []

                def connect(serve):
                    opened.append("remote")
                    serve(self.report)

                workers = [Worker(lambda serve: serve(self.report)), Worker(connect, ready_ms=60_000)]
                plan = Schedule(GRID, self.work, 8, workers)
                result = plan.run(on_demand=on_demand)
                self.assertEqual(opened, [] if on_demand else ["remote"])
                self.assertEqual(result["receipts"], [self.report(k) for k in sorted(self.parts)])

    def test_unused_worker_can_join_after_a_decline_or_retirement(self):
        for decline in (True, False):
            with self.subTest(decline=decline):
                opened, ran = [], []

                def first(serve):
                    opened.append("first")
                    if decline:
                        raise Unavailable()
                    serve(lambda k: ran.append(k) or self.report(k))

                def second(serve):
                    self.assertEqual(opened, ["first"])
                    self.assertEqual(len(ran), int(not decline))
                    opened.append("second")
                    serve(lambda k: ran.append(k) or self.report(k))

                workers = [Worker(first, available=lambda: False), Worker(second, ready_ms=60_000)]
                result = dispatch(GRID, self.work, 8, workers, on_demand=True)
                self.assertEqual(opened, ["first", "second"])
                self.assertCountEqual(ran, self.parts)
                self.assertEqual(len(result["receipts"]), 8)

    def test_on_demand_opens_the_only_compatible_worker(self):
        def worker(allowed):
            times = {c["id"]: 100 if c["id"] in allowed else None for c in self.work["cases"]}

            def execute(k):
                self.assertTrue(allowed.issuperset(self.parts[k]["cases"]))
                return self.report(k)

            return Worker(lambda serve: serve(execute), ready_ms=60_000, case_ms=times)

        first = set(self.parts[1]["cases"])
        others = {c["id"] for c in self.work["cases"]} - first
        unused = Worker(
            lambda _: self.fail("unexpected start"),
            case_ms={k: None for k in first | others},
        )
        workers = [worker(first), worker(others), unused]
        result = dispatch(GRID, self.work, 8, workers, on_demand=True)
        self.assertEqual(len(result["receipts"]), 8)

    def test_reconsider_a_delayed_start_when_a_result_is_overdue(self):
        started, late = threading.Event(), threading.Event()
        taken = []

        def busy(k):
            taken.append(k)
            started.set()
            self.assertTrue(late.wait(10), "no second connection after a missed estimate")
            return self.report(k)

        def fallback(serve):
            self.assertTrue(started.wait(10))
            late.set()
            serve(lambda k: taken.append(k) or self.report(k))

        costs = {c["id"]: 5 for c in self.work["cases"]}
        workers = [Worker(lambda serve: serve(busy), case_ms=costs), Worker(fallback, ready_ms=100)]
        dispatch(GRID, self.work, 8, workers, on_demand=True)
        self.assertCountEqual(taken, self.parts)

    def test_immediate_connection_can_miss_its_deadline_in_the_same_tick(self):
        work = dict(self.work, cases=[{"id": "only", "ms": 10}])
        part, = grid_json(GRID, ["matrix", "2"], work)["include"]
        self.parts = {1: part}
        opened = threading.Event()
        taken = []

        def slow(serve):
            self.assertTrue(opened.wait(3), "the controller never requested the backup")
            serve(lambda _: self.fail("shard already assigned"))

        def backup(serve):
            def execute(k):
                taken.append(k)
                opened.set()
                return self.report(k)

            serve(execute)

        workers = [Worker(slow), Worker(backup, case_ms={"only": 200})]
        # The initial decision and both connection requests share a clock tick.
        with patch("dispatch.time.monotonic_ns", return_value=0):
            dispatch(GRID, work, 2, workers, on_demand=True)
        self.assertEqual(taken, [1])

    def test_a_small_overrun_does_not_pay_for_an_unused_connection(self):
        plan = Schedule(GRID, self.work, 8, [
            Worker(None), Worker(None), Worker(None, ready_ms=5_000)
        ])
        plan.arriving.clear()
        plan.idle.update([0, 1])
        plan.unopened.add(2)
        self.assertEqual(len(assign(plan, 0)), 2)
        self.assertEqual(plan.propose(201), [])
        self.assertEqual(plan.next_change(201), 5_200)
        # Without a new result Grid would propose opening the last slot.
        self.assertEqual([slot for slot, _ in plan.propose(5_200)], [2])
        # If a result arrives first, use the idle slot immediately.
        plan.finish(0, self.report(plan.running[0][0]), 202)
        self.assertEqual([slot for slot, _ in plan.propose(202)], [0])

    def test_a_late_connection_keeps_its_full_preparation_time(self):
        plan = Schedule(GRID, self.work, 8, [Worker(None), Worker(None, ready_ms=2_000)])
        plan.arriving.clear()
        plan.idle.add(0)
        plan.unopened.add(1)
        self.assertEqual([slot for slot, _ in plan.propose(30_000)], [0])
        plan.idle.remove(0)
        self.assertEqual([slot for slot, _ in plan.propose(31_000)], [1])
        plan.prepare(1, 31_000)
        self.assertEqual(list(plan.expected(31_001)), [(1, 33_000)])
        self.assertEqual(len(plan.pending), 8)

    def test_no_fallback_after_an_uncertain_launch(self):
        started = []

        def lost(k):
            started.append(k)
            raise EOFError("lost reply")

        workers = [
            Worker(lambda serve: serve(lost)),
            Worker(lambda _: self.fail("replayed an uncertain launch"), ready_ms=60_000),
        ]
        with self.assertRaisesRegex(EOFError, "lost reply"):
            dispatch(GRID, self.work, 8, workers, on_demand=True)
        self.assertEqual(len(started), 1)

    def test_a_queued_connection_stops_on_failure(self):
        from concurrent.futures import ThreadPoolExecutor

        opened = []

        def fail(serve):
            opened.append("first")
            raise EOFError("lost connection")

        def delayed(serve):
            opened.append("second")
            serve(self.report)

        # The second connection cannot begin until the first task exits.
        with patch("dispatch.ThreadPoolExecutor", return_value=ThreadPoolExecutor(max_workers=1)):
            with self.assertRaisesRegex(EOFError, "lost connection"):
                dispatch(GRID, self.work, 8, [Worker(fail), Worker(delayed)], on_demand=True)
        self.assertEqual(opened, ["first"])

    def test_on_demand_requires_a_boolean_before_any_connection(self):
        workers = [Worker(lambda _: self.fail("unexpected connection"))]
        with self.assertRaisesRegex(ValueError, "on_demand"):
            dispatch(GRID, self.work, 8, workers, on_demand=1)

    def test_release_a_slot_while_other_platforms_have_pending_work(self):
        # A connection on the other platform needs the same reservation.
        # Only one of the two can hold it at a time.
        freed = threading.Event()
        first = set(self.parts[1]["cases"])

        def connect(serve):
            def run(k):
                self.assertEqual(k, 1)
                return self.report(k)

            serve(run)
            freed.set()

        def join(serve):
            self.assertTrue(freed.wait(10), "idle slot held the reservation")
            serve(self.report)

        local = {c["id"]: 10 if c["id"] in first else None for c in self.work["cases"]}
        other = {k: 20 if ms is None else None for k, ms in local.items()}
        workers = [Worker(connect, case_ms=local), Worker(join, case_ms=other)]
        report = dispatch(GRID, self.work, 8, workers)
        self.assertEqual(report["receipts"], [self.report(i) for i in sorted(self.parts)])

    def test_late_idle_connection_can_close_before_the_last_result(self):
        started, closed = threading.Event(), threading.Event()
        work = dict(self.work, cases=self.work["cases"][:1])
        part, = grid_json(GRID, ["matrix", "2"], work)["include"]
        self.parts = {part["shard"]: part}

        def run(k):
            started.set()
            self.assertTrue(closed.wait(10), "unused connection held for a running shard")
            return self.report(k)

        def late(serve):
            self.assertTrue(started.wait(10))
            serve(lambda k: self.fail("repeated shard"))
            closed.set()

        report = dispatch(GRID, work, 2, [Worker(lambda serve: serve(run)), Worker(late)])
        self.assertEqual(report["receipts"], [self.report(part["shard"])])

    def test_failed_early_cleanup_stops_the_run(self):
        # The second connection can join only after the cleanup error.
        failed = threading.Event()
        first = set(self.parts[1]["cases"])
        started = []

        class Traced(Queue):
            def put(self, value):
                super().put(value)
                if isinstance(value, tuple) and value[0] == "error":
                    failed.set()

        def one(serve):
            serve(self.report)
            raise RuntimeError("cleanup failed")

        def two(serve):
            self.assertTrue(failed.wait(10))
            serve(started.append)

        times = {c["id"]: 10 if c["id"] in first else None for c in self.work["cases"]}
        with patch("dispatch.Queue", Traced), self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            dispatch(GRID, self.work, 8, [Worker(one, case_ms=times), Worker(two)])
        self.assertEqual(started, [])

    def test_cleanup_must_succeed(self):
        def fail_on_close(serve):
            serve(self.report)
            raise RuntimeError("unconfirmed cleanup")

        with self.assertRaisesRegex(RuntimeError, "cleanup"):
            dispatch(GRID, self.work, 8, [Worker(fail_on_close)])

    def test_changed_or_incomplete_receipts_stop_dispatch(self):
        for change in (
            "revision", "plan", "shard", "missing", "repeated", "skipped",
            "unknown", "case_field", "boolean", "absent", "null",
        ):
            with self.subTest(change=change):
                seen = []

                def wrong(k):
                    seen.append(k)
                    receipt = self.report(k)
                    if change == "missing":
                        receipt["cases"].pop()
                    elif change == "repeated":
                        receipt["cases"].append(receipt["cases"][0])
                    elif change == "skipped":
                        receipt["cases"][0]["status"] = "skipped"
                    elif change == "case_field":
                        receipt["cases"][0]["extra"] = 1
                    elif change == "boolean":
                        receipt["shard"] = True
                    elif change == "absent":
                        del receipt["plan"]
                    elif change == "null":
                        return None
                    else:
                        receipt[change] = "changed"
                    return receipt

                with self.assertRaisesRegex(ValueError, "receipt"):
                    dispatch(GRID, self.work, 8, [Worker(lambda serve: serve(wrong))])
                self.assertEqual(len(seen), 1)

    def test_reject_incompatible_plans_before_connecting(self):
        def forbidden(serve):
            self.fail("unexpected connection")

        for work, count, worker in [
            (self.work, 0, Worker(forbidden)),
            (self.work, 65, Worker(forbidden)),
            (dict(self.work, workers=[]), 8, Worker(forbidden)),
            (self.work, 8, Worker(forbidden, case_ms={"other": 5})),
            (self.work, 8, Worker(forbidden, ready_ms=-1)),
            (self.work, 8, Worker(forbidden, case_ms=[])),
            (self.work, 8, Worker(forbidden, case_ms={c["id"]: False for c in self.work["cases"]})),
        ]:
            with self.assertRaises(ValueError):
                dispatch(GRID, work, count, [worker])

    def test_local_command_and_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp).resolve() / "repo"
            repo.mkdir()
            env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "VAPOR_GRID"))}
            env.update(
                HOME=tmp,
                USERPROFILE=tmp,
                VAPOR_GRID_STATE=str(repo.parent / "queue"),
                VAPOR_GRID_LOAD="0",
                VAPOR_GRID_SQUEEZE="0",
                VAPOR_GRID_MAX_WAIT="5",
            )

            def run(*cmd, data="", status=0):
                p = subprocess.run(
                    cmd, input=data, cwd=repo, env=env, text=True, capture_output=True, timeout=30
                )
                self.assertEqual(p.returncode, status, p.stderr)
                return p.stdout.strip()

            run("git", "init", "-q")
            run("git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
                "commit", "--allow-empty", "-qm", "fixture")
            work = dict(self.work, revision=run("git", "rev-parse", "HEAD"))
            invoke = [sys.executable, "-ISB", SCRIPT, GRID, "2", "4", "--",
                      sys.executable, "-ISB", "-c"]
            driver = "import sys;[print('grid-case ok', c) for c in sys.argv[1:]]"
            report = run(*invoke, driver, data=json.dumps(work))
            self.assertEqual(run(GRID, "verify", "4", data=report), "All 16 cases passed once.")
            self.assertEqual(run(*invoke, "pass", data=json.dumps(work), status=1), "")
            duplicate = '{"cases":[],' + json.dumps(work)[1:]
            self.assertEqual(run(*invoke, driver, data=duplicate, status=1), "")

            completed = [[], []]

            def worker(i):
                costs = {c["id"]: None if k % 3 == i else 80 for k, c in enumerate(work["cases"])}

                def execute(k):
                    raw = run(GRID, "shard", "4", str(k), "--", sys.executable, "-ISB",
                              "-c", driver, data=json.dumps(plan.work))
                    receipt = json.loads(raw)
                    for case in receipt["cases"]:
                        self.assertIsNotNone(costs[case["id"]])
                        completed[i].append(case["id"])
                    return receipt

                return Worker(lambda serve: serve(execute), case_ms=costs)

            plan = Schedule(GRID, work, 4, [worker(0), worker(1)], group_by_support=True)
            grouped = plan.run()
            self.assertTrue(all(completed))
            self.assertCountEqual(completed[0] + completed[1], [c["id"] for c in work["cases"]])
            self.assertEqual(run(GRID, "verify", "4", data=json.dumps(grouped)),
                             "All 16 cases passed once.")
            with_original = dict(grouped, work=work)
            self.assertEqual(run(GRID, "verify", "4", data=json.dumps(with_original), status=2), "")


if __name__ == "__main__":
    unittest.main()

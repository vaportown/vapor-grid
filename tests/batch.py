"""Test the public batch CLI with private queues and disposable checkouts."""

import json
import os
import queue
import threading
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

BIN = str(Path(sys.argv.pop(1)).resolve())


class Batch(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.home = Path(scratch.name).resolve()
        self.repo = self.home / "project"
        self.repo.mkdir()
        self.cfg = self.home / ".config" / "vapor-grid"
        self.cfg.mkdir(mode=0o700, parents=True)
        self.queue = self.home / "queue"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "VAPOR_GRID"))}
        self.env.update(
            HOME=str(self.home),
            USERPROFILE=str(self.home),
            VAPOR_GRID_STATE=str(self.queue),
            VAPOR_GRID_LOAD="0",
            VAPOR_GRID_SQUEEZE="0",
            VAPOR_GRID_MAX_WAIT="4",
        )
        self.checks = {}
        self.marker = self.home / "runs"
        self.git("init", "-q")
        self.git("config", "user.email", "checks@example.com")
        self.git("config", "user.name", "Fixture")
        (self.repo / "file").write_text("original\n")
        self.git("add", "file")
        self.git("commit", "-qm", "fixture")

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.repo, env=self.env, timeout=10
        ).strip()

    def start(self, *args, **changes):
        proc = subprocess.Popen(
            [BIN, *args],
            env=dict(self.env, **changes),
            cwd=self.repo,
            text=True,
            stdout=-1,
            stderr=-1,
            stdin=-1,
        )

        def finish():
            if proc.poll() is None:
                proc.terminate()
            proc.communicate(timeout=10)

        self.addCleanup(finish)
        return proc

    def result(self, proc, code=0, data=""):
        out, err = proc.communicate(data, timeout=25)
        self.assertEqual(proc.returncode, code, (out, err))
        return out, err

    def cli(self, *args, code=0, data="", **env):
        return self.result(self.start(*args, **env), code, data)

    def check(self, name, body="", **extra):
        # Two Windows appends can write at the same offset. Lock only the
        # marker update so check bodies can wait for one another.
        script = f"""
import os, sys, time
from pathlib import Path
sys.path.insert(0, {str(Path(__file__).resolve().parents[1])!r})
import native
root = Path({str(self.home)!r})
p = root / "runs"
with (root / "runs.lock").open("a") as guard:
    native.lock(guard.fileno())
    with p.open("a") as f:
        print({name!r}, file=f)
""" + body
        self.checks[name] = dict(
            cwd=str(self.repo),
            command=[sys.executable, "-ISB", "-c", script],
            mem=extra.pop("mem", 0.1),
            **extra,
        )
        (self.cfg / "checks.json").write_text(json.dumps(self.checks))

    def batch(self, jobs, **extra):
        value = dict(jobs=jobs, **extra)
        (self.cfg / "batches.json").write_text(json.dumps({"sample": value}))

    def wait_file(self, path):
        until = time.monotonic() + 12
        while not path.is_file() and time.monotonic() < until:
            time.sleep(0.02)
        self.assertTrue(path.is_file(), str(path))

    def test_dag_explains_and_runs_a_complete_batch(self):
        self.check("prepare", "(root/'start').touch()")
        self.check("one", "assert (root/'start').is_file();print('grid-case ok alpha')")
        self.check("two", "assert (root/'start').is_file();print('grid-case ok beta')")
        self.check("end", "assert len(p.read_text().splitlines())==4")
        self.batch(
            [
                dict(check="prepare"),
                dict(check="one", needs=["prepare"], cases=["alpha"]),
                dict(check="two", needs=["prepare"], cases=["beta"]),
                dict(check="end", needs=["one", "two"]),
            ],
            slots={"local": 2},
        )
        plan = json.loads(self.cli("plan", "sample")[0])
        self.assertEqual(len(plan["steps"]), 4)
        self.assertEqual(plan["steps"][0]["check"], "prepare")
        self.assertFalse(self.marker.exists())
        self.cli("batch", "sample")
        ran = self.marker.read_text().splitlines()
        self.assertEqual((ran[0], ran[-1]), ("prepare", "end"))
        self.assertCountEqual(ran, ["prepare", "one", "two", "end"])
        data = json.loads(self.cli("history", "sample")[0])
        self.assertEqual(len(data), 4)
        self.assertTrue(all(s["outcome"] == "passed" and s["target"] == "local" for s in data))
        self.assertNotIn(str(self.home), json.dumps(data))

    def test_reserve_local_slots_for_checks_without_a_fast_alternative(self):
        jobs = []
        for i in range(5):
            fixed, flexible = f"fixed{i}", f"flexible{i}"
            self.check(fixed)
            self.check(flexible)
            jobs.append(dict(check=fixed, on={"local": 999}))
            jobs.append(dict(check=flexible, on={"local": 1000, "builder": 1010}))

        def plan(wait):
            out, _ = self.cli("plan", "sample", VAPOR_GRID_MAX_WAIT=wait)
            data = json.loads(out)
            self.assertTrue(data["complete"])
            self.assertEqual(len(data["steps"]), len(jobs))
            self.assertEqual(max(s["finish_ms"] for s in data["steps"]), 5050)
            for s in data["steps"]:
                self.assertEqual(s["target"] == "local", s["check"].startswith("fixed"))

        self.batch(jobs)
        plan("10")
        # A slow alternative is eligible but cannot finish with the faster plan.
        for job in jobs[::2]:
            job["on"]["builder"] = 5000
        self.batch(jobs[::-1])
        plan("4.1")
        self.assertFalse(self.marker.exists())

    def test_short_checks_can_save_a_tight_batch(self):
        jobs = []
        for i in range(9):
            name = f"job{i}"
            self.check(name)
            jobs.append(dict(check=name, on={"local": 5000 if i == 0 else 100}))
        self.batch(jobs)
        data = json.loads(self.cli("plan", "sample", VAPOR_GRID_MAX_WAIT="1")[0])
        self.assertTrue(data["complete"])
        self.assertEqual(data["steps"][-1]["check"], "job0")
        self.assertEqual(data["steps"][-1]["start_ms"], 800)
        self.assertFalse(self.marker.exists())

    def test_two_single_slots_split_independent_checks_past_eight(self):
        jobs = []
        # Longest first leaves 81 ms on one slot and 77 on the other.
        for i, ms in enumerate([32, 32, 32, 32, 8, 7, 6, 5, 4]):
            name = f"case{i}"
            self.check(name)
            jobs.append(dict(check=name, on={"local": ms, "builder": ms}))
        self.batch(jobs)
        plan = json.loads(self.cli("plan", "sample")[0])
        self.assertTrue(plan["complete"])
        for target in ("local", "builder"):
            steps = [s for s in plan["steps"] if s["target"] == target]
            self.assertEqual(sum(s["finish_ms"] - s["start_ms"] for s in steps), 79)
            self.assertEqual(steps[-1]["finish_ms"], 79)
        self.assertFalse(self.marker.exists())

    def test_dependency_change_and_coverage_are_fail_closed(self):
        for body in [
            "pass",
            "print('grid-case skipped alpha')",
            "print('grid-case ok alpha');print('grid-case ok alpha')",
            "print('grid-case ok extra')",
            "Path('file').write_text('changed')",
        ]:
            with self.subTest(body=body):
                self.check("one", body)
                self.check("end")
                cases = [] if "write_text" in body else ["alpha"]
                self.batch([dict(check="one", cases=cases), dict(check="end", needs=["one"])])
                self.cli("batch", "sample", code=1)
                self.assertNotIn("end", self.marker.read_text().splitlines())
                (self.repo / "file").write_text("original\n")

    def test_invalid_batch_starts_nothing(self):
        self.check("a")
        self.check("b")
        for jobs in [
            [],
            [dict(check="absent")],
            [dict(check="a", needs=["absent"])],
            [dict(check="a", needs=["b"]), dict(check="b", needs=["a"])],
            [dict(check="a"), dict(check="a")],
            [dict(check="a", cases=["x"]), dict(check="b", cases=["x"])],
            [dict(check="a", on={"-bad": 1})],
            [dict(check="a", on={"local": 0})],
            [dict(check="a", command=["oops"])],
        ]:
            with self.subTest(jobs=jobs):
                self.batch(jobs)
                self.cli("batch", "sample", code=2)
        self.batch([dict(check="a")])
        self.cli("batch", "sample", code=2, VAPOR_GRID="0")
        (self.repo / "untracked").touch()
        self.cli("batch", "sample", code=2)
        self.assertFalse(self.marker.exists())

    def test_never_replay_a_launched_exit_75_or_unknown(self):
        for status in (75, 255):
            self.check("once", f"raise SystemExit({status})")
            self.batch([dict(check="once")])
            self.cli("batch", "sample", code=1 if status == 75 else 255)
            self.assertEqual(self.marker.read_text().splitlines(), ["once"])
            self.marker.unlink()

    def test_interactive_limit_stays_prelaunch(self):
        self.check("a")
        self.batch([dict(check="a")])
        self.cli("batch", "sample", code=75, VAPOR_GRID_LOAD="3", VAPOR_GRID_MAX_WAIT="0")
        self.assertFalse(self.marker.exists())
        self.assertIn("No running", self.cli("jobs")[0])

    def test_plan_reads_pressure_memory_disk_and_lanes_without_probe(self):
        self.check("a", lane="same")
        self.batch([dict(check="a", on={"local": 1, "builder": 200})])
        self.assertIn("sample (1 check)", self.cli("plan")[0])
        self.assertIn("builder", self.cli("hosts")[0])

        def plan(**changes):
            return json.loads(self.cli("plan", "sample", **changes)[0])

        self.assertEqual(plan()["steps"][0]["target"], "local")
        for env, reason in [
            ({"VAPOR_GRID_LOAD": "3"}, "pressure"),
            ({"VAPOR_GRID_POOL_GB": "0.01"}, "memory"),
        ]:
            result = plan(**env)
            self.assertEqual(result["blocked"][0]["reason"], reason)
            self.assertEqual(result["steps"][0]["target"], "builder")
        policy = self.cfg / "config.json"
        policy.write_text(json.dumps({"disk_reserve_gib": 4294967295}))
        self.assertEqual(plan()["blocked"][0]["reason"], "disk")
        self.assertFalse(plan(VAPOR_GRID_LOCAL="1")["complete"])
        policy.unlink()
        marker = self.home / "busy"
        busy = self.start(
            "run",
            "--lane",
            "same",
            "--",
            sys.executable,
            "-c",
            f"from pathlib import Path;Path({str(marker)!r}).touch();input()",
        )
        self.wait_file(marker)
        held = plan()
        self.assertFalse(held["complete"])
        self.assertEqual([row["reason"] for row in held["blocked"]], ["lane", "lane"])
        self.result(busy, data="\n")
        self.assertTrue(plan()["complete"])
        self.assertFalse(self.marker.exists())

    def test_ci_shards_and_receipts(self):
        rev = self.git("rev-parse", "HEAD").decode()
        work = dict(
            revision=rev, cases=[dict(id=chr(97 + i), ms=w) for i, w in enumerate([3, 3, 2, 2, 2])]
        )

        def matrix(n, req=work, code=0):
            return self.cli("matrix", str(n), data=json.dumps(req), code=code)[0]

        original = matrix(2)
        self.assertEqual(original, matrix(2))
        parts = json.loads(original)["include"]
        self.assertEqual(sorted(part["estimated_ms"] for part in parts), [6, 6])
        self.assertCountEqual([case for part in parts for case in part["cases"]], list("abcde"))
        receipts = [
            dict(
                shard=p["shard"],
                plan=p["plan"],
                revision=rev,
                cases=[dict(id=c, status="passed") for c in p["cases"]],
            )
            for p in parts
        ]

        def verify(items, code=2):
            return self.cli(
                "verify", "2", data=json.dumps(dict(work=work, receipts=items)), code=code
            )

        verify(receipts[::-1], 0)
        attempt = dict(work, context="linux-1-2")
        self.assertNotEqual(original, matrix(2, attempt))
        self.cli("verify", "2", data=json.dumps(dict(work=attempt, receipts=receipts)), code=2)
        matrix(2, dict(work, context="other/attempt"), 2)
        verify(receipts[:1])
        verify([receipts[0]] * 2)
        for change in [
            dict(revision="0" * 40),
            dict(plan="f" * 64),
            dict(cases=[]),
            dict(cases=receipts[1]["cases"]),
            dict(cases=receipts[0]["cases"] * 2),
            dict(cases=[dict(row, status="skipped") for row in receipts[0]["cases"]]),
        ]:
            verify([{**receipts[0], **change}, receipts[1]])
        matrix(0, code=2)
        matrix(257, code=2)
        matrix(2, dict(work, cases=[dict(id="bad/value", ms=1)]), 2)
        matrix(2, dict(work, cases=work["cases"] * 2), 2)
        self.assertEqual(len(json.loads(matrix(9))["include"]), 5)

    def test_heterogeneous_shards_keep_their_index_and_exclude_idle_workers(self):
        work = dict(
            revision=self.git("rev-parse", "HEAD").decode(),
            cases=[dict(id=k, ms=n) for k, n in [("a", 12000), ("b", 6000), ("c", 6000)]],
            workers=[
                dict(ready_ms=0, time_percent=100),
                dict(ready_ms=60000, time_percent=100),
                dict(ready_ms=0, time_percent=50),
            ],
        )
        data = json.dumps(work)
        plan = json.loads(self.cli("matrix", "3", data=data)[0])["include"]
        self.assertEqual([(p["shard"], p["estimated_ms"]) for p in plan], [(1, 6000), (3, 9000)])
        script = "import sys;[print('grid-case ok', name) for name in sys.argv[1:]]"

        def part(i, code=0):
            return self.cli("shard", "3", str(i), "--", sys.executable, "-ISB", "-c", script,
                            data=data, code=code)[0]

        part(2, code=2)
        receipts = [json.loads(part(i)) for i in (3, 1)]

        def verify(items, code=2):
            return self.cli("verify", "3", data=json.dumps(dict(work=work, receipts=items)),
                            code=code)[0]

        self.assertIn("All 3 cases passed once.", verify(receipts, code=0))
        verify(receipts[:1])
        verify([dict(receipts[0], shard=2), receipts[1]])
        verify(receipts + [dict(receipts[0], shard=2, cases=[])])
        work["workers"][1]["ready_ms"] -= 1
        verify(receipts)
        for invalid in ([], work["workers"][:2], work["workers"] * 2):
            self.cli("matrix", "3", data=json.dumps(dict(work, workers=invalid)), code=2)
        for change in [dict(time_percent=0), dict(time_percent=10001), dict(ready_ms=-1),
                       dict(ready_ms=86400001), dict(host="example"), dict(time_percent=1.5)]:
            workers = [dict(work["workers"][0], **change), *work["workers"][1:]]
            self.cli("matrix", "3", data=json.dumps(dict(work, workers=workers)), code=2)

    def test_case_costs_exclude_unsupported_workers_before_launch(self):
        work = dict(
            revision=self.git("rev-parse", "HEAD").decode(),
            workers=[dict(ready_ms=0, time_percent=100), dict(ready_ms=5, time_percent=50),
                     dict(ready_ms=50, time_percent=125)],
            cases=[dict(id="desktop", ms=[8, None, None]), dict(id="linux", ms=[None, 9, None]),
                   dict(id="codec", ms=[300, 1, 150]), dict(id="lint", ms=6)],
        )
        data = json.dumps(work)
        plan = json.loads(self.cli("matrix", "3", data=data)[0])["include"]
        # Absolute times already include the worker's speed. Only lint uses the percentage.
        self.assertEqual([(p["shard"], p["estimated_ms"], sorted(p["cases"])) for p in plan],
                         [(1, 14, ["desktop", "lint"]), (2, 15, ["codec", "linux"])])
        driver = "import sys;[print('grid-case ok', name) for name in sys.argv[1:]]"
        receipts = [json.loads(self.cli("shard", "3", str(i), "--", sys.executable, "-ISB", "-c", driver,
                                        data=data)[0]) for i in (1, 2)]
        self.assertIn("All 4 cases passed once.", self.cli("verify", "3",
                      data=json.dumps(dict(work=work, receipts=receipts)))[0])
        work["cases"][2]["ms"][2] = None
        self.cli("verify", "3", data=json.dumps(dict(work=work, receipts=receipts)), code=2)

        self.cli("matrix", "3", data=json.dumps(dict(work, workers=None)), code=2)
        for invalid in ([], [1, 2], [1, 2, 3, 4], [None] * 3, [1, 0, 2], [1, -1, None],
                        [1, 1.5, 2], [True, 1, 2], [1, 86400001, 2], [1, "host", 2]):
            work["cases"][0]["ms"] = invalid
            bad = json.dumps(work)
            self.cli("matrix", "3", data=bad, code=2)
            self.cli("shard", "3", "1", "--", sys.executable, "-ISB", "-c",
                     f"open({str(self.marker)!r}, 'w').close()", data=bad, code=2)
            self.assertFalse(self.marker.exists())

    def test_verification_has_room_for_receipts_near_the_inventory_limit(self):
        def compact(data):
            return json.dumps(data, separators=(",", ":"))

        work = dict(
            revision=self.git("rev-parse", "HEAD").decode(),
            workers=[dict(ready_ms=0, time_percent=100)] * 256,
            cases=[dict(id=f"t{i:04}", ms=[1] * 256) for i in range(3800)],
        )
        raw = compact(work)
        limit = 2 * 1024 * 1024
        self.assertLess(len(raw), limit)
        parts = json.loads(self.cli("matrix", "256", data=raw)[0])["include"]
        receipts = [
            dict(shard=p["shard"], revision=p["revision"], plan=p["plan"],
                 cases=[dict(id=name, status="passed") for name in p["cases"]])
            for p in parts
        ]
        report = compact(dict(work=work, receipts=receipts))
        self.assertGreater(len(report), limit)
        self.assertIn("All 3800 cases passed once.", self.cli("verify", "256", data=report)[0])
        self.cli("verify", "256", data=report.ljust(2 * limit + 1), code=2)
        self.cli("matrix", "256", data=raw.ljust(limit + 1), code=2)
        # A larger combined input must leave the inventory limit intact.
        work["cases"].extend(dict(id=f"t{i:04}", ms=[1] * 256) for i in range(3800, 4000))
        _, err = self.cli("verify", "256", data=compact(dict(work=work, receipts=receipts)), code=2)
        self.assertIn("inventory exceeds 2 MiB", err)

    def test_ready_work_precedes_a_later_reservation_in_the_preview(self):
        for check in ("hold", "pinned", "flex"):
            self.check(check)
        self.batch([
            dict(check="hold", on={"local": 6000}),
            dict(check="pinned", on={"local": 5000}),
            dict(check="flex", on={"local": 100, "other": 7000}),
        ])
        plan = json.loads(self.cli("plan", "sample", VAPOR_GRID_MAX_WAIT="30")[0])
        self.assertEqual([step["start_ms"] for step in plan["steps"]], [0, 0, 6000])
        self.assertCountEqual([step["check"] for step in plan["steps"][:2]], ["hold", "flex"])

    def test_shorter_job_first_can_meet_both_start_deadlines(self):
        self.check("long")
        self.check("short")
        self.batch([dict(check="long", on={"local": 5000}),
                    dict(check="short", on={"local": 100})])
        plan = json.loads(self.cli("plan", "sample", VAPOR_GRID_MAX_WAIT="0.5")[0])
        self.assertTrue(plan["complete"], plan)
        self.assertEqual([(s["check"], s["start_ms"]) for s in plan["steps"]],
                         [("short", 0), ("long", 100)])
        # Both deadlines start when the common prerequisite finishes.
        self.check("setup")
        self.batch([dict(check="setup", on={"local": 7000}),
                    dict(check="long", needs=["setup"], on={"local": 5000}),
                    dict(check="short", needs=["setup"], on={"local": 100})])
        plan = json.loads(self.cli("plan", "sample", VAPOR_GRID_MAX_WAIT="0.5")[0])
        self.assertTrue(plan["complete"], plan)
        self.assertEqual([(s["check"], s["start_ms"]) for s in plan["steps"]],
                         [("setup", 0), ("short", 7000), ("long", 7100)])

    def test_keep_the_only_fitting_slot_for_the_pinned_job(self):
        self.check("flex", mem=0.6)
        self.check("pinned", mem=0.6)

        def plan(peer_ms):
            self.batch(
                [
                    dict(check="flex", on={"local": 1000, "builder": peer_ms}),
                    dict(check="pinned", on={"local": 500}),
                ],
                slots={"local": 2},
            )
            p = json.loads(self.cli("plan", "sample", VAPOR_GRID_POOL_GB="1")[0])
            self.assertTrue(p["complete"], p)
            return {step["check"]: step for step in p["steps"]}

        together = plan(1100)
        self.assertEqual(together["flex"]["target"], "builder")
        self.assertEqual(together["pinned"]["target"], "local")
        self.assertEqual(max(s["finish_ms"] for s in together.values()), 1100)
        waiting = plan(3000)
        self.assertEqual(waiting["flex"]["target"], "local")
        self.assertEqual(max(s["finish_ms"] for s in waiting.values()), 1500)

    def test_wait_for_this_batch_to_free_memory_before_a_slower_handoff(self):
        # A pinned check is running when a dependency finishes. Its slot is
        # cheaper to wait for than sending the next check to a slow peer.
        def until(marker):
            return ("end=time.monotonic()+10;"
                    f"""exec("while not (root/'{marker}').exists() and time.monotonic()<end: time.sleep(.01)");"""
                    f"assert (root/'{marker}').exists()")

        self.check("hold", "(root/'ready').touch();" + until("go"), mem=0.6)
        self.check("prepare", until("ready"))
        self.check("release", "(root/'go').touch()")
        self.check("flex", mem=0.6)
        self.batch(
            [
                dict(check="hold", on={"local": 3000}),
                dict(check="prepare", on={"local": 100}),
                # A late release must not hide hold's predicted return.
                dict(check="release", needs=["prepare"], on={"local": 1}),
                dict(check="flex", needs=["prepare"], on={"local": 100, "builder": 60000}),
            ],
            slots={"local": 2},
        )
        # The invalid path makes any attempted handoff fail before a connection.
        limits = dict(VAPOR_GRID_POOL_GB="1", VAPOR_GRID_SSH_CONFIG="invalid", VAPOR_GRID_MAX_WAIT="15")
        preview = json.loads(self.cli("plan", "sample", **limits)[0])
        self.assertEqual({s["target"] for s in preview["steps"]}, {"local"})
        self.assertTrue(preview["complete"])
        try:
            self.cli("batch", "sample", **limits)
        finally:
            (self.home / "go").touch()
        events = json.loads(self.cli("history", "sample")[0])
        self.assertEqual([(r["check"], r["target"]) for r in events if r["check"] == "flex"],
                         [("flex", "local")])

    def test_a_result_can_release_siblings_waiting_for_its_dependent(self):
        # A sibling that inherits the reporter's pipe can keep it open until
        # the deadline. The coordinator needs EOF to start the dependent.
        def wait_for(names):
            return f"""
end = time.monotonic() + 10
while not all((root/name).exists() for name in {names!r}):
    if time.monotonic() >= end:
        raise SystemExit("waiting for {', '.join(names)}")
    time.sleep(.01)
"""

        siblings = ["one", "two", "three"]
        for name in siblings:
            self.check(name, f"(root/'{name}').touch();" + wait_for(["go"]))
        self.check("report", wait_for(siblings) + "print('grid-case ok ready')")
        self.check("release", "(root/'go').touch()")
        self.batch(
            [dict(check=name) for name in siblings]
            + [dict(check="report", cases=["ready"]), dict(check="release", needs=["report"])],
            slots={"local": len(siblings) + 1},
        )
        try:
            self.cli("batch", "sample", VAPOR_GRID_MAX_WAIT="15")
        finally:
            (self.home / "go").touch()
        self.assertCountEqual(self.marker.read_text().splitlines(), siblings + ["report", "release"])

    def test_one_available_reservation_and_another_destination(self):
        self.check("one", mem=0.6)
        self.check("two", mem=0.6)
        self.batch(
            [dict(check="one"), dict(check="two", on={"local": 1, "builder": 5})],
            slots={"local": 2},
        )

        def plan():
            return json.loads(self.cli("plan", "sample", VAPOR_GRID_POOL_GB="1")[0])

        self.assertCountEqual([s["target"] for s in plan()["steps"]], ["local", "builder"])
        self.batch([dict(check="one"), dict(check="two")], slots={"local": 2})
        p = plan()
        self.assertTrue(p["complete"])
        self.assertEqual([s["start_ms"] for s in p["steps"]], [0, 1000])
        self.cli("batch", "sample", VAPOR_GRID_POOL_GB="1")
        self.assertCountEqual(self.marker.read_text().splitlines(), ["one", "two"])
        self.assertEqual(
            [s["outcome"] for s in json.loads(self.cli("history", "sample")[0])],
            ["passed", "passed"],
        )
        self.checks["one"]["command"] = ["cargo", "clean"]
        self.checks["two"]["command"] = ["cargo", "build", "--release"]
        (self.cfg / "checks.json").write_text(json.dumps(self.checks))
        p = json.loads(self.cli("plan", "sample")[0])
        self.assertEqual(len(p["steps"]), 1)
        self.assertEqual(p["blocked"][0]["reason"], "lane")

    @unittest.skipIf(os.name == "nt", "flock test uses a POSIX queue lock")
    def test_wait_expiry_while_inspecting_the_queue_cannot_start_a_command(self):
        import fcntl

        self.check("one")
        self.batch([dict(check="one")])
        self.queue.mkdir(mode=0o700)
        with (self.queue / "lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            proc = self.start("batch", "sample", VAPOR_GRID_MAX_WAIT="0.001")
            time.sleep(0.25)
            fcntl.flock(lock, fcntl.LOCK_UN)
        self.result(proc, 75)
        self.assertFalse(self.marker.exists())
        self.cli("batch", "sample", VAPOR_GRID_MAX_WAIT="0")
        self.assertTrue(self.marker.exists())

    def test_sharing_is_concurrent_only_and_opt_in(self):
        self.check("suite", "exec(\"while not (root/'go').exists(): time.sleep(.025)\")")
        self.batch([dict(check="suite")], share=True, environment="fixture-v1")
        owner = self.start("batch", "sample")
        self.wait_file(self.marker)
        waiter = self.start("batch", "sample")
        lines = queue.Queue()
        reader = threading.Thread(target=lambda: lines.put(waiter.stderr.readline()), daemon=True)
        reader.start()
        try:
            self.assertIn("joining", lines.get(timeout=10))
        finally:
            (self.home / "go").touch()
            reader.join(timeout=2)
        self.result(owner)
        self.result(waiter)
        self.assertEqual(self.marker.read_text().splitlines(), ["suite"])
        self.cli("batch", "sample")
        self.assertEqual(self.marker.read_text().splitlines(), ["suite", "suite"])

    @unittest.skipIf(os.name == "nt", "POSIX executable replacement")
    def test_a_replaced_executable_cannot_supply_a_shared_success(self):
        tool = self.home / "tool"
        tool.write_text(
            '#!/bin/sh\ntouch "$HOME/runs"\nwhile [ ! -f "$HOME/go" ]; do sleep .05; done\n'
        )
        tool.chmod(0o700)
        self.addCleanup((self.home / "go").touch)
        checks = dict(suite=dict(command=[str(tool)], cwd=str(self.repo), mem=0.1))
        (self.cfg / "checks.json").write_text(json.dumps(checks))
        self.batch([dict(check="suite")], share=True, environment="fixture-v1")
        owner = self.start("batch", "sample")
        try:
            self.wait_file(self.marker)
            second = self.home / "next"
            second.write_text("#!/bin/sh\nexit 0\n")
            second.chmod(0o700)
            second.replace(tool)
        finally:
            (self.home / "go").touch()
        self.assertIn("executable changed", self.result(owner, 2)[1])

    @unittest.skipIf(os.name == "nt", "POSIX coordinator interruption")
    def test_interrupted_owner_keeps_the_actual_command_reserved(self):
        self.check(
            "suite",
            "exec(\"while not (root/'go').exists(): time.sleep(.025)\");(root/'done').touch()",
        )
        self.batch([dict(check="suite")], share=True, environment="fixture-v1")
        owner = self.start("batch", "sample")
        try:
            self.wait_file(self.marker)
            waiter = self.start("batch", "sample")
            lines = queue.Queue()
            reader = threading.Thread(
                target=lambda: lines.put(waiter.stderr.readline()), daemon=True
            )
            reader.start()
            self.assertIn("joining", lines.get(timeout=10))
            reader.join(timeout=2)
            owner.terminate()
            owner.wait(timeout=5)
            self.result(waiter, 255)
            self.assertIn("check suite", self.cli("jobs")[0])
            self.assertEqual(self.marker.read_text().splitlines(), ["suite"])
        finally:
            (self.home / "go").touch()
        self.wait_file(self.home / "done")

    def test_recent_timings_change_a_plan_but_never_satisfy_it(self):
        self.check("one")
        self.batch([dict(check="one", on={"local": 100, "builder": 200})])
        self.cli("batch", "sample")
        history = self.queue / "history.json"
        sample = json.loads(history.read_text())[0]

        def choice():
            return json.loads(self.cli("plan", "sample")[0])["steps"][0]["target"]

        slow = dict(sample, elapsed_ms=300)
        history.write_text(json.dumps([slow] * 2 + [dict(slow, outcome="failed")]))
        self.assertEqual(choice(), "local")
        history.write_text(json.dumps([slow] * 3))
        self.assertEqual(choice(), "builder")
        history.write_text(json.dumps([dict(slow, timestamp_ms=0)] * 3))
        self.assertEqual(choice(), "local")
        self.cli("batch", "sample")
        self.assertEqual(self.marker.read_text().splitlines(), ["one", "one"])

    def test_shard_requires_this_checkout_and_a_passing_command_for_every_case(self):
        work = dict(
            revision=self.git("rev-parse", "HEAD").decode(),
            cases=[dict(id=name, ms=5) for name in "abcd"],
        )
        script = "import sys;[print('grid-case ok', name) for name in sys.argv[1:]]"

        def shard(index, command=script, code=2, source=work):
            return self.cli(
                "shard",
                "2",
                str(index),
                "--",
                sys.executable,
                "-c",
                command,
                data=json.dumps(source),
                code=code,
            )

        receipts = []
        for i in [1, 2]:
            out, err = shard(i, code=0)
            self.assertIn("grid-case ok", err)
            receipts.append(json.loads(out))
        self.cli("verify", "2", data=json.dumps(dict(work=work, receipts=receipts)))
        for command in [
            "pass",
            script + ";sys.exit(75)",
            script + ";print('grid-case ok a')",
            script + ";open('untracked','w').close()",
        ]:
            out, _ = shard(1, command)
            self.assertEqual(out, "")
        (self.repo / "untracked").unlink()
        shard(1, source=dict(work, revision="f" * 40))
        shard(0)
        shard(3)


if __name__ == "__main__":
    unittest.main()

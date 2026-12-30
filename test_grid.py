"""Run with: python3 ~/.local/share/vapor-grid/test_grid.py   (fake tools, private queue)"""

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from pathlib import Path
from unittest import mock

import grid

FAKE = '#!/bin/sh\necho "start $(basename $0) $*" >> "$OUT"\n[ -n "$FAKE_SLEEP" ] && sleep $FAKE_SLEEP\n[ -n "$FAKE_NEST" ] && FAKE_NEST= FAKE_SLEEP= cargo build\necho "end $*" >> "$OUT"\nexit ${FAKE_EXIT:-0}\n'


class Shim(unittest.TestCase):
    def setUp(self):
        self.d = os.path.realpath(tempfile.mkdtemp(prefix="vapor-grid-test-"))
        d = self.d
        for x in ("shim", "real", "a", "b"):
            os.mkdir(f"{d}/{x}")
        for t in ("cargo", "swift", "swiftc", "xcrun", "xcodebuild"):
            os.symlink(f"{HERE}/shim", f"{d}/shim/{t}")
            with open(f"{d}/real/{t}", "w") as f:
                f.write(FAKE)
            os.chmod(f"{d}/real/{t}", 0o755)
        self.out = f"{d}/out"
        open(self.out, "w").close()
        self.env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("VAPOR_GRID", "CARGO"))
        }
        self.env.update(
            PATH=f"{d}/shim:{d}/real:/usr/bin:/bin",
            OUT=self.out,
            VAPOR_GRID_PYTHON=sys.executable,
            CARGO_BUILD_JOBS="8",
            VAPOR_GRID_STATE=f"{d}/state",
            VAPOR_GRID_SQUEEZE="0",
            VAPOR_GRID_POOL_GB="20",
        )
        # Always exercise the shim and implementation beside this test file.
        home = Path(d) / "home"
        (home / ".local/share").mkdir(parents=True)
        (home / ".local/share/vapor-grid").symlink_to(HERE)
        self.env.update(HOME=str(home), VAPOR_GRID_LOAD="0")
        self.procs = []

    def tearDown(self):
        for p in self.procs:
            if p.poll() is None:
                p.kill()
            p.wait()
            p.stderr.close()
        shutil.rmtree(self.d)

    def go(self, *cmd, cwd="a", **env):
        p = subprocess.Popen(
            cmd,
            cwd=f"{self.d}/{cwd}",
            env={**self.env, **env},
            stderr=subprocess.PIPE,
            text=True,
        )
        self.procs.append(p)
        return p

    def lines(self):
        return Path(self.out).read_text().splitlines()

    def until(self, f, s=25):
        end = time.time() + s
        while time.time() < end:
            if f():
                return
            time.sleep(0.05)
        self.fail(f"timed out; saw {self.lines()} {self.jobs()}")

    def jobs(self):
        try:
            return json.loads(Path(f"{self.d}/state/state.json").read_text())
        except (OSError, ValueError):
            return {"running": [], "waiting": []}

    def test_light_commands_never_touch_the_queue(self):
        for c in (
            ["cargo", "metadata"],
            ["cargo", "--version"],
            ["cargo", "+x", "fmt"],
            ["cargo", "build", "--help"],
            ["swift", "--version"],
            ["swift", "build", "--show-bin-path"],
            ["swiftc", "--version"],
            ["xcrun", "--show-sdk-path"],
            ["xcrun", "swift", "--version"],
            ["cargo", "run"],
            ["xcodebuild", "-showBuildSettings"],
            ["xcrun", "xcodebuild", "-list"],
        ):
            self.assertEqual(self.go(*c).wait(25), 0)
        self.assertFalse(os.path.exists(f"{self.d}/state"))

    def test_arguments_and_exit_code_survive(self):
        self.assertEqual(
            self.go("cargo", "test", "--", "a b", "*", FAKE_EXIT="7").wait(25), 7
        )
        self.assertIn("start cargo test -- a b *", self.lines())

    def test_xcrun_swift_is_queued(self):
        p = self.go("xcrun", "swift", "build", "-j", "2", FAKE_SLEEP="30")
        self.until(lambda: self.jobs()["running"])
        self.until(lambda: "start xcrun swift build -j 2" in self.lines())
        self.assertEqual(
            (self.jobs()["running"][0]["mem"], self.jobs()["running"][0]["pid"]),
            (3.0, p.pid),
        )

    def test_waits_until_memory_is_free_even_after_a_hard_kill(self):
        a = self.go("cargo", "build", FAKE_SLEEP="60", VAPOR_GRID_POOL_GB="8")
        self.until(lambda: len(self.lines()) == 1)
        b = self.go("cargo", "build", cwd="b", VAPOR_GRID_POOL_GB="8")
        self.until(lambda: self.jobs()["waiting"])
        time.sleep(2)
        self.assertIsNone(b.poll())
        self.assertEqual(len(self.lines()), 1)
        a.send_signal(signal.SIGKILL)
        self.assertEqual(b.wait(25), 0)
        self.assertIn("waiting for a turn", b.stderr.read())

    def test_parallel_when_it_fits(self):
        self.go("cargo", "build", "-j2", FAKE_SLEEP="60")
        self.go("cargo", "build", "-j2", cwd="b", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 2)

    def test_same_target_folder_takes_turns(self):
        a = self.go("cargo", "build", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 1)
        b = self.go("cargo", "test")
        self.until(lambda: self.jobs()["waiting"])
        time.sleep(2)
        self.assertIsNone(b.poll())
        self.assertEqual(self.go("cargo", "build", "--release").wait(25), 0)
        a.kill()
        self.assertEqual(b.wait(25), 0)

    def test_nested_build_does_not_deadlock(self):
        self.assertEqual(
            self.go("cargo", "build", FAKE_NEST="1", VAPOR_GRID_POOL_GB="1").wait(25), 0
        )
        self.assertEqual(len(self.lines()), 4)

    def test_a_lane_runs_one_job_at_a_time(self):
        run = lambda *c, **k: self.go(sys.executable, f"{HERE}/grid.py", "run", *c, **k)
        a = run("--mem", "3", "--lane", "render", "--", "cargo", "one", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 1)
        b = run("--lane", "render", "--mem", "3", "--", "cargo", "two")
        self.until(lambda: self.jobs()["waiting"])
        self.assertEqual(run("--lane", "other", "--", "cargo", "three").wait(25), 0)
        time.sleep(2)
        self.assertIsNone(b.poll())
        a.kill()
        self.assertEqual(b.wait(25), 0)
        self.assertIn("the render lane is busy", b.stderr.read())

    def test_deadline_cannot_bypass_a_busy_lane_or_memory_budget(self):
        a = self.go("cargo", "build", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 1)
        for folder, pool in (("a", "20"), ("b", "8")):
            with self.subTest(folder=folder):
                b = self.go(
                    "cargo",
                    "test",
                    cwd=folder,
                    VAPOR_GRID_POOL_GB=pool,
                    VAPOR_GRID_MAX_WAIT="0.2",
                )
                self.assertEqual(b.wait(25), os.EX_TEMPFAIL)
                self.assertIn("did not start", b.stderr.read())
                self.assertEqual(len(self.lines()), 1)
                self.assertEqual(self.jobs()["waiting"], [])
                self.assertEqual([j["pid"] for j in self.jobs()["running"]], [a.pid])
        a.kill()
        a.wait()
        self.assertEqual(self.go("cargo", "build", VAPOR_GRID_MAX_WAIT="0").wait(25), 0)

    def test_interrupted_waiter_does_not_block_the_next_build(self):
        a = self.go("cargo", "build", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 1)
        b = self.go("cargo", "test")
        self.until(lambda: self.jobs()["waiting"])
        b.send_signal(signal.SIGINT)
        self.assertEqual(b.wait(25), 130)
        a.kill()
        a.wait()
        self.assertEqual(self.go("cargo", "test").wait(25), 0)
        self.assertEqual(self.lines().count("start cargo test"), 1)

    def test_broken_queue_cannot_start_unreserved_work(self):
        open(f"{self.d}/state", "w").close()
        p = self.go("cargo", "build")
        self.assertEqual(p.wait(25), 75)
        self.assertIn("cannot confirm a reservation", p.stderr.read())
        os.remove(f"{self.d}/state")
        os.mkdir(f"{self.d}/state", 0o700)
        with open(f"{self.d}/state/state.json", "w") as f:
            f.write("{nope")
        self.assertEqual(self.go("cargo", "build").wait(25), 75)
        self.assertFalse(self.lines())
        self.assertEqual(Path(f"{self.d}/state/state.json").read_text(), "{nope")

    def test_xcodebuild_heavy_actions_respect_pressure(self):
        for argv in [
            ("xcodebuild", "-scheme", "Demo", "build"),
            ("xcrun", "xcodebuild", "test"),
        ]:
            self.assertEqual(
                self.go(*argv, VAPOR_GRID_LOAD="3", VAPOR_GRID_MAX_WAIT="0").wait(25),
                75,
            )
        self.assertFalse(self.lines())

    def test_sandboxed_job_sees_others_and_queues(self):
        a = self.go("cargo", "build", FAKE_SLEEP="60")
        self.until(lambda: len(self.lines()) == 1)
        prof = f'(version 1)(deny default)(allow process-fork)(allow process-exec)(allow file-read*)(allow sysctl-read)(allow file-write* (subpath "{self.d}") (literal "/dev/null"))'
        b = self.go(
            "/usr/bin/sandbox-exec",
            "-p",
            prof,
            "/bin/sh",
            f"{self.d}/shim/cargo",
            "build",
        )
        self.until(lambda: self.jobs()["waiting"])
        time.sleep(2)
        self.assertIsNone(b.poll())
        a.kill()
        a.wait()
        self.assertEqual(b.wait(25), 0, b.stderr.read())
        self.assertNotIn("without the queue", b.stderr.read())


class Pressure(unittest.TestCase):
    def test_compressor_unavailable_uses_vm_stat(self):
        with (
            mock.patch.dict(
                os.environ,
                {
                    "VAPOR_GRID_POOL_GB": "20",
                    "VAPOR_GRID_LOAD": "0",
                    "VAPOR_GRID_SQUEEZE": "",
                },
            ),
            mock.patch.object(
                grid,
                "sysctl",
                side_effect=lambda k: 2**30 if k == b"hw.memsize" else None,
            ),
            mock.patch.object(
                subprocess,
                "check_output",
                return_value="Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages occupied by compressor: 19661.\n",
            ),
        ):
            self.assertAlmostEqual(grid.squeeze(), 0.30, places=3)
            self.assertEqual(grid.pool_now(), 12)

    def test_unknown_pressure_is_conservative(self):
        with (
            mock.patch.dict(
                os.environ,
                {
                    "VAPOR_GRID_POOL_GB": "20",
                    "VAPOR_GRID_LOAD": "0",
                    "VAPOR_GRID_SQUEEZE": "",
                },
            ),
            mock.patch.object(grid, "sysctl", return_value=None),
        ):
            self.assertIsNone(grid.squeeze())
            self.assertEqual(grid.pool_now(), 6)

    def test_cpu_backlog_reduces_the_pool(self):
        with mock.patch.dict(
            os.environ,
            {
                "VAPOR_GRID_POOL_GB": "20",
                "VAPOR_GRID_SQUEEZE": "0.02",
                "VAPOR_GRID_LOAD": "4",
            },
        ):
            self.assertEqual(grid.pool_now(), 6)

    def test_zero_compression_is_a_reading(self):
        with (
            mock.patch.dict(
                os.environ, {"VAPOR_GRID_LOAD": "0", "VAPOR_GRID_SQUEEZE": ""}
            ),
            mock.patch.object(
                grid,
                "sysctl",
                side_effect=lambda k: 2**30 if k == b"hw.memsize" else 0,
            ),
        ):
            self.assertEqual(grid.squeeze(), 0)


class Order(unittest.TestCase):
    J = staticmethod(
        lambda pid, mem, since=0, key=None: dict(pid=pid, mem=mem, since=since, key=key)
    )

    def test_small_job_passes_a_blocked_one_only_for_a_while(self):
        s = {"running": [self.J(1, 15)], "waiting": [self.J(2, 8), self.J(3, 3)]}
        self.assertEqual(
            [grid.may_start(s, 3, 20, t) for t in (10, 1000)], [True, False]
        )
        self.assertFalse(grid.may_start(s, 2, 20, 10))

    def test_an_oversized_job_runs_alone(self):
        self.assertTrue(
            grid.may_start({"running": [], "waiting": [self.J(2, 50)]}, 2, 6, 0)
        )
        self.assertFalse(
            grid.may_start(
                {"running": [self.J(1, 1)], "waiting": [self.J(2, 50)]}, 2, 6, 0
            )
        )

    def test_two_waiters_do_not_claim_the_same_room(self):
        self.assertFalse(
            grid.may_start(
                {"running": [self.J(1, 12)], "waiting": [self.J(2, 6), self.J(3, 6)]},
                3,
                20,
                0,
            )
        )

    def test_a_reused_pid_is_not_the_old_job(self):
        me = os.getpid()
        self.assertTrue(grid.alive({"pid": me, "start": grid.started(me)}))
        self.assertFalse(grid.alive({"pid": me, "start": 5}))
        z = subprocess.Popen(["true"])
        time.sleep(0.5)
        self.assertIsNone(grid.started(z.pid))
        z.wait()


class Grouping(unittest.TestCase):
    def test_grouped_job_count_and_manifest_stay_with_the_build(self):
        with tempfile.TemporaryDirectory() as temp, mock.patch.dict(os.environ, {}, clear=True):
            manifest = Path(temp).resolve() / "Cargo.toml"
            manifest.write_text("[workspace]\n")
            expected = grid.describe("cargo", [
                "build", "--release", "--jobs", "1", "--manifest-path", str(manifest),
            ])
            for args in (
                ["build", "-qrj1", "-m", str(manifest)],
                ["build", "-qrm" + str(manifest), "-j1"],
                ["run", "-qrm=" + str(manifest), "-j1", "arg", "-j8"],
            ):
                self.assertEqual(grid.describe("cargo", args), expected)

    def test_release_in_a_short_option_group_reserves_the_release_profile(self):
        def job(pid, args):
            key = grid.describe("cargo", args.split())[1]
            return {"key": key, "mem": 1, "pid": pid, "since": 0}

        clean = job(1, "clean --release")
        for args, overlaps in (
            ("build -qr", True),
            ("run placeholder -qr", False),
            ("r arg -rq", False),
            ("run --bin cli arg -qr", False),
            ("run --bin=cli arg -qr", False),
            ("run -qF feature arg -qr", False),
            ("run -qr arg", True),
            ("run --bin cli -qr arg", True),
            ("run -qF feature -r arg", True),
            ("--color never r -vvr arg", True),
            ("run -qr arg --profile dev --target-dir other", True),
            ("run arg --release", False),
            ("test filter -qr", True),
            ("build -rq", True),
            ("build -vvr", True),
            ("build -qrj2", True),
            ("build -q -r", True),
            ("build -qFr", False),
            ("build -prelease", False),
            ("build -Fr", False),
            ("build -qr --target-dir other", False),
            ("test -- -qr --release", False),
            ("test -- --profile release", False),
        ):
            other = job(2, args)
            for first, second in ((clean, other), (other, clean)):
                state = {"running": [first], "waiting": [second]}
                self.assertEqual(grid.same_key(state, second["pid"], second["key"]), overlaps, args)
                self.assertEqual(grid.may_start(state, second["pid"], 16, 1), not overlaps, args)
        self.assertEqual(job(1, "clean -qr")["key"], clean["key"])

    def test_clean_reserves_all_profiles_and_keeps_its_place(self):
        def job(pid, args):
            key = grid.describe("cargo", args.split())[1]
            return {"key": key, "mem": 1, "pid": pid, "since": 0}

        dev, clean, release = job(1, "build"), job(2, "clean"), job(3, "build -r")
        for first, second in [(release, clean), (clean, release), (dev, clean)]:
            state = {"running": [first], "waiting": [second]}
            self.assertTrue(grid.same_key(state, second["pid"], second["key"]))
            self.assertFalse(grid.may_start(state, second["pid"], 16, 1))
        state = {"running": [dev], "waiting": [clean, release, job(4, "clean --target-dir other")]}
        self.assertFalse(grid.may_start(state, 3, 16, 1))
        self.assertTrue(grid.may_start(state, 4, 16, 1))
        state["waiting"][0] = job(2, "clean --profile test")
        self.assertTrue(grid.may_start(state, 3, 16, 1))

    def test_cargo_config_groups_workspaces_and_keeps_distinct_profiles(self):
        with tempfile.TemporaryDirectory() as temp, mock.patch.dict(os.environ, {}, clear=True):
            root = Path(temp).resolve()
            keys = []
            for project in ("a", "b"):
                work = root / project
                (work / ".cargo").mkdir(parents=True)
                (work / "src").mkdir()
                (work / "Cargo.toml").write_text("[workspace]\n")
                (work / ".cargo/config.toml").write_text('[build]\ntarget-dir="../shared"\n')
                with mock.patch("os.getcwd", return_value=str(work / "src")):
                    key = grid.describe("cargo", ["test"])[1]
                    self.assertEqual(key, f"cargo:{root}/shared:dev")
                    self.assertNotEqual(grid.describe("cargo", ["build", "-r"])[1], key)
                    keys.append(key)
                    with mock.patch.dict(os.environ, CARGO_BUILD_TARGET_DIR="build", CARGO_TARGET_DIR="top"):
                        self.assertIn("/src/top:", grid.describe("cargo", ["test"])[1])
                        self.assertIn("/src/arg:", grid.describe("cargo", ["test", "--target-dir=arg"])[1])
            state = {"running": [{"pid": 1, "mem": 2, "key": keys[0]}],
                     "waiting": [{"pid": 2, "mem": 2, "key": keys[1], "since": 0}]}
            self.assertFalse(grid.may_start(state, 2, 16, 1))

    def test_cargo_config_ambiguity_recommends_a_lane(self):
        with mock.patch.object(grid, "say") as say:
            self.assertIsNone(grid.describe("cargo", ["--config", "overrides.toml", "test"])[1])
            self.assertIn("--lane", say.call_args.args[0])
            say.reset_mock()
            grid.describe("cargo", ["test", "--", "--config", "not-a-cargo-flag"])
            say.assert_not_called()

    def test_cargo_test_filter_cannot_change_output_grouping(self):
        normal = grid.describe("cargo", ["test"])
        for words in (
            ["install"],
            ["--", "install"],
            ["bench"],
            ["check"],
            ["--", "--release"],
        ):
            self.assertEqual(grid.describe("cargo", ["test", *words]), normal)
        self.assertIsNone(
            grid.describe("cargo", ["+stable", "--color", "always", "install", "a"])[1]
        )
        self.assertIn(":release", grid.describe("cargo", ["bench"])[1])

    def test_swift_subfolder_has_the_same_scratch_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            (root / "Package.swift").touch()
            child = root / "Sources/Test"
            child.mkdir(parents=True)
            with mock.patch("os.getcwd", return_value=str(root)):
                expected = grid.describe("swift", ["test"])[1]
            with mock.patch("os.getcwd", return_value=str(child)):
                self.assertEqual(grid.describe("swift", ["test"])[1], expected)
                self.assertNotEqual(
                    grid.describe("swift", ["test", "--scratch-path", "scratch"])[1],
                    expected,
                )


if __name__ == "__main__":
    unittest.main()

"""Placement regressions. All launches use disposable synthetic inputs."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import grid as b


class Admission(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.d = Path(tmp.name)
        self.state = self.d / "queue"
        self.env = dict(
            os.environ,
            VAPOR_GRID_SQUEEZE="0.05",
            VAPOR_GRID_LOAD="3",
            VAPOR_GRID_STATE=str(self.state),
            VAPOR_GRID_MAX_WAIT="0.15",
        )
        self.marker = self.d / "started"

    def launch(self, **kw):
        return subprocess.run(
            [
                sys.executable,
                "-ISB",
                str(HERE / "grid.py"),
                "run",
                "--",
                "/usr/bin/touch",
                str(self.marker),
            ],
            cwd=self.d,
            env={**self.env, **kw},
            timeout=10,
            capture_output=True,
            text=True,
        )

    def test_bad_arguments_never_launch(self):
        for args in [
            ["--mem", "nan", "--"],
            ["--mem", "invalid", "--"],
            ["--lane", "", "--"],
            ["--unknown"],
            [],
        ]:
            r = subprocess.run(
                [
                    sys.executable,
                    "-ISB",
                    str(HERE / "grid.py"),
                    "run",
                    *args,
                    "/usr/bin/touch",
                    str(self.marker),
                ],
                env={**self.env, "VAPOR_GRID_LOAD": "0"},
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(r.returncode, 2)
            self.assertFalse(self.marker.exists())

    def test_hot_mac_does_not_admit_first_job(self):
        r = self.launch()
        self.assertEqual(r.returncode, 75, r.stderr)
        self.assertFalse(self.marker.exists())
        self.assertEqual(
            json.loads((self.state / "state.json").read_text())["waiting"], []
        )

    def test_compressed_mac_does_not_admit_first_job(self):
        self.assertEqual(
            self.launch(VAPOR_GRID_LOAD="0.4", VAPOR_GRID_SQUEEZE="0.47").returncode, 75
        )
        self.assertFalse(self.marker.exists())

    def test_malformed_reading_cannot_launch_unqueued(self):
        self.assertEqual(self.launch(VAPOR_GRID_LOAD="NaN").returncode, 75)
        self.assertFalse(self.marker.exists())

    def test_busy_machine_with_broken_queue_does_not_fall_through(self):
        self.state.touch()
        self.assertEqual(self.launch().returncode, 75)
        self.assertFalse(self.marker.exists())

    def test_local_command_when_cool(self):
        r = self.launch(VAPOR_GRID_LOAD="0.23")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertTrue(self.marker.exists())


import io
import zipfile

import placement as p
import worker as w


class Rules(unittest.TestCase):
    def test_check_eligibility(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            for command in (
                "cargo test -p a some::test -- --nocapture",
                "cargo clippy --workspace --all-targets -- -D warnings",
                "cargo check --locked -j2",
                "swift test --filter MyTests",
            ):
                tool, *args = command.split()
                self.assertTrue(p.eligible(tool, args), command)
            for command in (
                "cargo build --release",
                "cargo test --target-dir /tmp/result",
                "cargo test --ignored",
                "cargo test -- --ignored",
                "cargo test --no-run",
                "cargo test -- --include-ignored",
                "cargo test --config a=b",
                "cargo check --message-format=json",
                "swift test --scratch-path .build",
                "swift build",
                "cargo clippy --fix",
                "cargo install",
                "swift test --disable-sandbox",
                "cargo test -j20",
                "cargo test -- -Z",
                "cargo check --token=example",
                "sh -c hello",
            ):
                tool, *args = command.split()
                self.assertFalse(p.eligible(tool, args), command)
            self.assertTrue(p.eligible("cargo", ["build"], True))
            os.environ["VAPOR_GRID_LOCAL"] = "1"
            self.assertFalse(p.eligible("cargo", ["test"]))

    def test_peer_requires_capacity_and_valid_samples(self):
        def reading(idle=72, load=3, power="AC", pressure=1, used=3, disk=55):
            head = f"16\n128\n{used}\n{pressure}"
            rows = "cpu\nhead\n0 0 100 1 1 1\n" + f"10 18 {idle} {load} 1 1\n" * 2
            with (
                mock.patch.object(
                    w,
                    "output",
                    side_effect=[head, f"Now drawing from '{power} Power'", rows],
                ),
                mock.patch.object(
                    w.shutil, "disk_usage", return_value=mock.Mock(free=disk * 2**30)
                ),
            ):
                return w.capacity(".")

        self.assertTrue(reading())
        for k in (
            dict(idle=2),
            dict(load=16),
            dict(power="Battery"),
            dict(pressure=2),
            dict(used=33),
            dict(load="nan"),
            dict(disk=33),
        ):
            self.assertFalse(reading(**k))

    def test_remote_keeps_target_exclusive_without_using_local_memory(self):
        s = dict(
            running=[dict(key="a", where="remote", mem=0)],
            waiting=[
                dict(key="a", pid=2, mem=3, since=1),
                dict(key="b", pid=3, mem=3, since=2),
            ],
        )
        self.assertFalse(b.may_start(s, 2, 6, 4))
        self.assertTrue(b.may_start(s, 3, 6, 4))
        self.assertTrue(b.same_key(s, 2, "a"))
        self.assertFalse(b.same_key(s, 3, "b"))

    def test_reject_non_source(self):
        for name in [
            ".ssh/host",
            "data/auth.json",
            "id_ed25519",
            "api/server.pem",
            "user/.env.local",
            ".aws/config",
            "secret.p12",
            "config.key",
            "a/../outside",
            "signing.mobileprovision",
            "private.sqlite",
        ]:
            with self.assertRaises(ValueError):
                p.source_path(name, "cargo")

    def test_archive_cannot_escape(self):
        with tempfile.TemporaryDirectory() as d:
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as a:
                member = zipfile.ZipInfo("../bad")
                member.external_attr = 0o100644 << 16
                a.writestr(member, b"")
            with self.assertRaises(ValueError):
                w.unpack(data.getvalue(), Path(d))


# The real worker runs in an isolated HOME behind local pipes. Only the two CPU
# samples and transport are simulated. No fixture can connect to the network.
WORKER = """
import os,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import worker as w
mode=os.environ['CASE']
if mode!='compile': w.versions=lambda tool:['fixture']
samples=iter([mode!='busy',mode!='changed'])
w.capacity=lambda folder: next(samples)
if mode=='mismatch':w.versions=lambda tool:['different']
def run(plan,root):
    path=Path.home()/'started'
    with path.open('a') as f: print(plan['tool'],*plan['args'],file=f)
    print("remote output",flush=True)
    if mode=='hold':
        import select
        select.select([0],[],[],15)
    if mode=='lost': return 255
    return 17
if mode=='spawn_error':
    def cannot_spawn(*args,**kwargs):
        import errno
        with (Path.home()/'attempts').open('a') as f: print('spawn',file=f)
        raise BlockingIOError(errno.EAGAIN, 'try again')
    w.subprocess.Popen=cannot_spawn
elif mode!='compile': w.execute=run
sys.exit(w.main())
"""
CLIENT = """
import os,sys
sys.path.insert(0,sys.argv[1])
import grid
grid.placement.command=lambda host: [sys.executable,'-ISBu','-c',sys.argv[2],sys.argv[1]]
if os.environ['CASE']!='compile': grid.placement.worker.versions=lambda tool:['fixture']
grid.POLL=.04
tool=sys.argv[3]
try: sys.exit(grid.main(['_wrap',tool,grid.placement.worker.TOOLS[tool],'--',*sys.argv[4:]]))
except KeyboardInterrupt: sys.exit(130)
"""


class Handoff(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        (self.home / "tmp").mkdir()
        self.repo = self.home / "src/sample"
        self.repo.mkdir(parents=True)
        self.config = self.home / ".config/vapor-grid/remote.json"
        self.config.parent.mkdir(parents=True)
        self.config.write_text(
            json.dumps(dict(host="builder", projects={str(self.repo): ["cargo"]}))
        )
        self.state = self.home / "state"
        self.marker = self.home / "started"
        self.env = dict(
            PATH="/opt/homebrew/bin:/usr/bin:/bin",
            HOME=str(self.home),
            VAPOR_GRID_LOAD="5",
            VAPOR_GRID_SQUEEZE=".1",
            VAPOR_GRID_STATE=str(self.state),
        )
        self.git("init", "-q")
        (self.repo / "Cargo.toml").write_text(
            '[package]\nname = "placement_probe"\nversion = "0.1.0"\nedition = "2021"\n'
        )
        (self.repo / "Cargo.lock").write_text(
            'version = 4\n[[package]]\nname = "placement_probe"\nversion = "0.1.0"\n'
        )
        (self.repo / "src").mkdir()
        (self.repo / "src/lib.rs").write_text(
            "#[test] fn remote() { assert_eq!(4,2+2) }\n"
        )
        self.git("add", "Cargo.lock", "Cargo.toml", "src/lib.rs")

    def git(self, *argv):
        subprocess.run(
            ["/usr/bin/git", *argv], cwd=self.repo, env=self.env, check=True, timeout=10
        )

    def start(self, case, *args, tool="cargo", limit=8, **kw):
        proc = subprocess.Popen(
            [sys.executable, "-ISBu", "-c", CLIENT, str(HERE), WORKER, tool, *args],
            cwd=self.repo,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={**self.env, "CASE": case, "VAPOR_GRID_MAX_WAIT": str(limit), **kw},
        )

        def cleanup():
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=20)

        self.addCleanup(cleanup)
        return proc

    def finish(self, proc, expected, timeout=45):
        out, err = proc.communicate(timeout=timeout)
        self.assertEqual(proc.returncode, expected, (out, err))
        return out, err

    def test_working_copy_and_untracked_files(self):
        (self.repo / "src/lib.rs").write_text("new version")
        with mock.patch.object(
            p,
            "git",
            side_effect=lambda *a: subprocess.check_output(
                ["/usr/bin/git", *a], cwd=self.repo
            ),
        ):
            data = p.snapshot(self.repo, "cargo")
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                self.assertEqual(z.read("src/lib.rs"), b"new version")
                self.assertEqual(
                    sorted(z.namelist()), ["Cargo.lock", "Cargo.toml", "src/lib.rs"]
                )
            (self.repo / "src/new.rs").touch()
            with self.assertRaises(ValueError):
                p.snapshot(self.repo, "cargo")
            (self.repo / "src/new.rs").unlink()
            (self.repo / "src/lib.rs").unlink()
            (self.repo / "src/lib.rs").symlink_to("../Cargo.lock")
            with self.assertRaises(OSError):
                p.snapshot(self.repo, "cargo")

    def test_opt_in_is_per_checkout_and_per_tool(self):
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            mock.patch.object(Path, "cwd", return_value=self.repo),
        ):
            self.assertIsNotNone(p.project("cargo", ["test"]))
            self.assertIsNone(p.project("swift", ["test"]))
            self.config.unlink()
            self.assertIsNone(p.project("cargo", ["test"]))
            self.config.write_text(
                json.dumps(dict(host="builder", projects={"~/src/other": ["cargo"]}))
            )
            self.assertIsNone(p.project("cargo", ["test"]))
            for host in ("-v", "host;cmd", "a b", "/tmp", ""):
                self.config.write_text(
                    json.dumps(dict(host=host, projects={str(self.repo): ["cargo"]}))
                )
                with self.assertRaises(ValueError):
                    p.project("cargo", ["test"])

    def test_public_cli_and_no_contact_without_opt_in(self):
        def run(*args):
            return subprocess.run(
                [sys.executable, "-ISB", str(HERE / "grid.py"), *args],
                cwd=self.repo,
                capture_output=True,
                text=True,
                env=self.env,
                timeout=5,
            )

        self.assertIn("builder", run("hosts").stdout)
        self.assertIn("src/lib.rs", run("files", "cargo").stdout)
        self.config.unlink()
        self.assertIn("Remote checks are off.", run("status").stdout)
        self.assertIn("No running", run("jobs").stdout)
        self.finish(self.start("exit", "test", limit=0.3), 75)
        self.assertFalse(self.marker.exists())

    def test_command_exit_and_output_once(self):
        out, err = self.finish(self.start("exit", "test", "--", "--nocapture"), 17)
        self.assertIn("remote output", out)
        self.assertIn("starting on the remote Mac", err)
        self.assertEqual(
            self.marker.read_text(), "cargo test --locked -- --nocapture\n"
        )
        self.assertFalse((self.repo / "target").exists())
        self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])

    @unittest.skipUnless(
        Path("/opt/homebrew/bin/cargo").exists(), "requires Homebrew Rust"
    )
    def test_compile_synthetic_fixture(self):
        out, err = self.finish(self.start("compile", "test", "--offline", limit=25), 0)
        self.assertIn("starting on the remote Mac", err)
        self.assertIn("1 passed", out)
        self.assertFalse((self.repo / "target").exists())

    def test_swift_package_runs_in_worker_and_cleans_up(self):
        # The worker uses the system toolchain, without the caller's DEVELOPER_DIR.
        if not Path("/usr/bin/xcrun").exists() or subprocess.run(
            ["/usr/bin/xcrun", "--find", "xctest"],
            env={"PATH": w.PATH, "HOME": str(self.home)},
            capture_output=True,
            timeout=15,
        ).returncode:
            reason = "The Swift fixture requires Xcode with XCTest selected system-wide"
            if os.environ.get("GITHUB_ACTIONS") == "true":
                self.fail(reason)
            self.skipTest(reason)
        self.config.write_text(
            json.dumps(dict(host="builder", projects={str(self.repo): ["swift"]}))
        )
        (self.repo / "Package.swift").write_text(
            """// swift-tools-version: 5.9
import PackageDescription
let package = Package(name: "Example", targets: [
    .target(name: "Example"),
    .testTarget(name: "ExampleTests", dependencies: ["Example"])
])
"""
        )
        sources = self.repo / "Sources/Example"
        tests = self.repo / "Tests/ExampleTests"
        sources.mkdir(parents=True)
        tests.mkdir(parents=True)
        (sources / "Twice.swift").write_text(
            "public func twice(_ n: Int) -> Int { n * 2 }\n"
        )
        (tests / "TwiceTests.swift").write_text(
            """import XCTest
import Example
final class TwiceTests: XCTestCase {
    func testTwice() { XCTAssertEqual(twice(21), 42) }
}
"""
        )
        self.git("add", "Package.swift", "Sources", "Tests")
        proc = self.start("compile", "test", "-j", "1", tool="swift", limit=30)
        out, err = self.finish(proc, 0, timeout=180)
        self.assertIn("starting on the remote Mac", err)
        self.assertIn("testTwice", out + err)
        self.assertFalse((self.repo / ".build").exists())
        self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])

    def test_no_retry_after_lost_receipt(self):
        self.finish(self.start("lost", "test"), 255)
        self.assertEqual(len(self.marker.read_text().splitlines()), 1)
        self.assertFalse((self.repo / "target").exists())

    def test_spawn_error_after_go_cannot_pass_or_retry(self):
        out, err = self.finish(self.start("spawn_error", "test"), 125)
        self.assertIn("starting on the remote Mac", err)
        self.assertIn("BlockingIOError", err)
        self.assertNotIn("busy", out)
        self.assertEqual((self.home / "attempts").read_text().splitlines(), ["spawn"])
        self.assertFalse(self.marker.exists())
        self.assertFalse((self.repo / "target").exists())
        self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])

    def test_unavailable_and_inputs_changed_do_not_run(self):
        for case in ["busy", "changed", "mismatch", "inputs"]:
            if case == "inputs":
                (self.repo / "new.rs").touch()
            out, err = self.finish(
                self.start(
                    case, "test", limit=1.5, VAPOR_GRID_STATE=str(self.home / case)
                ),
                75,
            )
            self.assertIn("did not start", err)
            self.assertFalse(self.marker.exists())
            self.assertFalse((self.repo / "target").exists())

    def test_competing_and_interrupted_jobs(self):
        proc = self.start("hold", "test")
        end = time.monotonic() + 10
        while (
            not self.marker.exists() and time.monotonic() < end and proc.poll() is None
        ):
            time.sleep(0.03)
        self.assertTrue(self.marker.exists())
        # A separate queue exercises the second, host-side reservation.
        self.finish(
            self.start(
                "exit",
                "check",
                limit=0.5,
                VAPOR_GRID_STATE=str(self.home / "different"),
            ),
            75,
        )
        self.finish(self.start("exit", "check", limit=0.5), 75)
        proc.send_signal(signal.SIGINT)
        self.finish(proc, 130)
        self.finish(self.start("exit", "test"), 17)
        self.assertEqual(len(self.marker.read_text().splitlines()), 2)
        self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])


class WorkerDisconnect(unittest.TestCase):
    def test_disconnect_reaps_a_child_that_ignores_term(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            (root / "src").mkdir()
            child = root / "child"
            fixture = """
import os, signal, sys, time
if not os.fork():
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    with open(sys.argv[1], "w") as f:
        print(os.getpid(), file=f)
time.sleep(15)
"""
            script = """
from pathlib import Path
import sys
sys.path.insert(0,sys.argv[1])
import worker
worker.TOOLS["fixture"]=sys.executable
sys.exit(worker.execute({"cwd":".","tool":"fixture","args":["-ISB","-c",sys.argv[3],sys.argv[4]]},Path(sys.argv[2])))
"""
            with subprocess.Popen(
                [
                    sys.executable,
                    "-ISB",
                    "-c",
                    script,
                    str(HERE),
                    str(root),
                    fixture,
                    str(child),
                ],
                stdin=subprocess.PIPE,
            ) as proc:
                end = time.monotonic() + 5
                while (
                    not child.exists() or not child.read_text()
                ) and time.monotonic() < end:
                    time.sleep(0.02)
                proc.stdin.close()
                self.assertEqual(proc.wait(8), 130)
                pid = int(child.read_text())
                try:
                    end = time.monotonic() + 1
                    while b.started(pid) is not None and time.monotonic() < end:
                        time.sleep(0.02)
                    self.assertIsNone(b.started(pid))
                finally:
                    if b.started(pid) is not None:
                        os.kill(pid, signal.SIGKILL)

    def test_explicit_run_looks_through_our_wrapper_only(self):
        import grid

        with tempfile.TemporaryDirectory() as tmp:
            tool = Path(tmp) / "cargo"
            tool.touch(mode=0o755)
            with (
                mock.patch.dict(w.TOOLS, cargo=str(tool)),
                mock.patch.object(grid, "queue") as queue,
            ):
                with mock.patch.dict(os.environ, PATH=f"{HERE}/shims:{tmp}"):
                    grid.main(["run", "--verify-only", "--", "cargo", "build"])
                    self.assertEqual(
                        queue.call_args.args[2], ("cargo", ["build"], True)
                    )
                other = Path(tmp) / "other"
                other.mkdir()
                (other / "cargo").touch(mode=0o755)
                with mock.patch.dict(os.environ, PATH=f"{HERE}/shims:{other}:{tmp}"):
                    grid.main(["run", "--", "cargo", "test"])
                    self.assertIsNone(queue.call_args.args[2])

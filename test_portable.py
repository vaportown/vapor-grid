"""Exercise the public CLI on each supported OS with an isolated queue."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import grid

CLI = [sys.executable, "-ISB", str(HERE / "grid.py")]


class Portable(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="grid with spaces ")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.state = self.root / "state"
        self.env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("GIT_", "VAPOR_GRID"))
        }
        self.env.update(
            HOME=str(self.root),
            USERPROFILE=str(self.root),
            VAPOR_GRID_STATE=str(self.state),
            VAPOR_GRID_LOAD="0",
            VAPOR_GRID_SQUEEZE="0",
            VAPOR_GRID_MAX_WAIT="0",
        )
        self.settings = self.root / ".config/vapor-grid/checks.json"
        self.settings.parent.mkdir(parents=True, mode=0o700)

    def cli(self, *args, code=0, **env):
        result = subprocess.run(
            [*CLI, *args],
            cwd=self.root,
            env={**self.env, **env},
            timeout=20,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, code, (result.stdout, result.stderr))
        return result

    def test_arbitrary_command_arguments_and_exit(self):
        self.assertIn("Remote checks are off.", self.cli("hosts").stdout)
        self.assertIn("reserv", self.cli("status").stdout)
        args = ["with spaces", "a&b", "", "--help", '"quoted"', "*", "$HOME"]
        ran = self.cli(
            "run",
            "--mem",
            "1.5",
            "--lane",
            "photos",
            "--",
            sys.executable,
            "-c",
            "import json,sys; print(json.dumps(sys.argv[1:])); sys.exit(23)",
            *args,
            code=23,
        )
        self.assertEqual(json.loads(ran.stdout), args)
        self.assertIn("No running", self.cli("jobs").stdout)
        self.assertNotIn("quoted", (self.state / "log.jsonl").read_text())

    def test_busy_lane_and_nested_call_across_processes(self):
        program = (
            "import subprocess,sys; "
            "subprocess.check_call(sys.argv[1:]); "
            "print('ready',flush=True); input()"
        )
        job = ["run", "--lane", "render", "--", sys.executable, "-c"]
        with subprocess.Popen(
            [*CLI, *job, program, *CLI, *job, "pass"],
            cwd=self.root,
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as first:
            try:
                self.assertEqual(first.stdout.readline().strip(), "ready")
                self.assertIn("running ", self.cli("jobs").stdout)
                failed = self.cli(*job, "raise AssertionError", code=75)
                self.assertIn("lane is busy", failed.stderr)
                self.cli("run", "--lane", "other", "--", sys.executable, "-c", "pass")
            finally:
                first.communicate("\n", timeout=12)
        self.assertEqual(first.returncode, 0)
        self.cli(*job, "pass")

    def test_missing_executable_and_bad_options(self):
        self.cli("run", "--", "no-such-program-grid-934", code=127)
        self.cli("run", "--lane", "../bad", "--", sys.executable, code=2)
        self.cli("run", "--mem", "nan", "--", sys.executable, code=2)
        self.cli(
            "run",
            "--",
            sys.executable,
            "-c",
            "raise AssertionError",
            VAPOR_GRID_LOAD="3",
            code=75,
        )
        self.assertIn("No running", self.cli("jobs").stdout)

    @unittest.skipUnless(sys.platform == "win32", "Windows command launchers")
    def test_native_batch_launcher(self):
        (self.root / "web-build.cmd").write_text("@echo %1\r\n")
        path = str(self.root) + os.pathsep + self.env["PATH"]
        result = self.cli("run", "--", "web-build", "test", PATH=path)
        self.assertEqual(result.stdout.strip(), "test")
        self.cli("run", "--", "web-build", "one&two", PATH=path, code=2)

    def test_process_identity_after_exit(self):
        proc = subprocess.Popen(
            [sys.executable, "-c", "input()"], stdin=subprocess.PIPE
        )
        try:
            birth = grid.started(proc.pid)
            self.assertTrue(birth)
            self.assertFalse(grid.alive(dict(pid=proc.pid, start=birth + 1)))
        finally:
            proc.communicate(b"\n", timeout=12)
        self.assertIsNone(grid.started(proc.pid))

    def test_named_check_runs_from_its_folder_without_git(self):
        d = self.root / "project"
        d.mkdir()
        self.settings.write_text(
            json.dumps(
                {
                    "web": {
                        "cwd": str(d),
                        "command": [
                            sys.executable,
                            "-c",
                            "import os; print(os.getcwd())",
                        ],
                        "lane": "build",
                        "mem": 3,
                    }
                }
            )
        )
        self.assertIn("web", self.cli("check").stdout)
        self.assertEqual(Path(self.cli("check", "web").stdout.strip()), d)
        self.assertEqual(json.loads((self.state / "log.jsonl").read_text())["mem"], 3)
        self.cli("check", "web", "surprise", code=2)

    def test_incoming_check_is_visible(self):
        self.settings.write_text(
            json.dumps(
                {
                    "web": {
                        "cwd": str(self.root),
                        "command": [sys.executable],
                        "accept": True,
                    }
                }
            )
        )
        hosts = self.cli("hosts").stdout
        self.assertNotIn("Remote checks are off.", hosts)
        self.assertIn("web", hosts)
        self.assertIn("incoming", self.cli("check").stdout)

    @unittest.skipIf(os.name == "nt", "Unix permissions")
    def test_unconfigured_group_writable_parent(self):
        self.settings.parent.parent.chmod(0o775)
        self.assertIn("Remote checks are off.", self.cli("hosts").stdout)
        self.settings.write_text("{}")
        self.cli("check", code=2)

    def test_backfill_preserves_lane_order(self):
        state = {
            "running": [dict(pid=1, mem=8, key="render")],
            "waiting": [
                dict(pid=2, mem=5, key="web", since=1),
                dict(pid=3, mem=1, key="web", since=2),
                dict(pid=4, mem=1, key="docs", since=3),
            ],
        }
        self.assertFalse(grid.may_start(state, 3, 10, 4))
        self.assertTrue(grid.may_start(state, 4, 10, 4))

    def test_native_outputs_block_running_and_waiting_conflicts(self):
        for output, key, blocked in (
            ("cargo:target:dev", "cargo:target:dev", True),
            ("cargo:target:*", "cargo:target:custom", True),
            ("cargo:target:release", "cargo:target:*", True),
            ("swift:build", "swift:build", True),
            ("cargo:target:dev", "cargo:target:release", False),
            ("cargo:target:*", "cargo:other:dev", False),
            ("cargo:target:*", "lane:explicit", False),
            (None, "lane:native", True),
            (None, "cargo:target:dev", False),
        ):
            named = dict(pid=2, key="lane:native", output=output, mem=1, since=1)
            wrapper = dict(pid=3, key=key, mem=1, since=2)
            # Even a waiter blocked on its named lane reserves the output.
            busy = dict(pid=1, key="lane:native", mem=1)
            for running, waiting in (([named], []), ([], [named]), ([busy], [named])):
                queue = dict(running=running, waiting=[*waiting, wrapper])
                with self.subTest(output=output, key=key, running=running):
                    self.assertEqual(grid.may_start(queue, 3, 10, 3), not blocked)
                    self.assertEqual(grid.same_key(queue, 3, key), blocked)

    def test_native_waiter_reserves_lane_when_output_is_busy(self):
        state = {
            "running": [dict(pid=1, mem=1, key="cargo:target:dev")],
            "waiting": [
                dict(pid=2, mem=1, key="lane:clean", output="cargo:target:*", since=1),
                dict(pid=3, mem=1, key="lane:clean", since=2),
                dict(pid=4, mem=1, key="cargo:target:release", since=2),
            ],
        }
        for job in state["waiting"]:
            with self.subTest(pid=job["pid"]):
                self.assertFalse(grid.may_start(state, job["pid"], 10, 3))
                self.assertTrue(grid.same_key(state, job["pid"], job["key"]))
                self.assertEqual(
                    grid.same_key(state, job["pid"], job["key"], remote=True),
                    job["pid"] != 2,
                )

    def test_queue_round_trip_preserves_native_reservations(self):
        self.state.mkdir(mode=0o700)
        path = self.state / "state.json"
        job = dict(start=17, managed=True, label="native", since=1, mem=2)
        rows = {
            "running": [
                dict(job, pid=1, key="lane:one", output="cargo:target:*"),
                dict(job, pid=2, key="lane:two", mem=0, where="remote", peer="host"),
            ],
            "waiting": [
                dict(job, pid=3, key="lane:three", output="swift:build", disk=[1, 2.5])
            ],
        }
        path.write_text(json.dumps(rows))
        with (
            mock.patch.object(grid, "STATE", str(self.state)),
            mock.patch.object(grid, "started", return_value=17),
            grid.state() as current,
        ):
            self.assertEqual(current, rows)
        self.assertEqual(json.loads(path.read_bytes()), rows)

    def test_windows_transfer_error_keeps_child_supervised(self):
        for error, expected in ((PermissionError(), 23), (KeyboardInterrupt(), 130)):
            with (
                self.subTest(error=error),
                mock.patch.object(grid.native, "WINDOWS", True),
                mock.patch.object(grid, "state") as state,
                mock.patch.object(grid, "started", return_value=4),
                mock.patch.object(grid.shutil, "which", return_value=sys.executable),
                mock.patch.object(grid.subprocess, "Popen") as spawn,
            ):
                ctx = state.return_value
                ctx.__enter__.return_value = {"running": [{"pid": os.getpid()}]}
                ctx.__exit__.side_effect = error
                child = spawn.return_value
                child.poll.return_value = None
                child.wait.return_value = 23
                self.assertEqual(grid.launch([sys.executable], True), expected)
                child.wait.assert_called_once()
                self.assertEqual(child.terminate.called, expected == 130)

    def test_cleanup_error_cannot_change_committed_outcome(self):
        check = grid.checks.Check(
            "web", self.root, ("node",), "web", 2, "builder", False
        )
        with (
            mock.patch.object(grid.checks, "configured", return_value={"web": check}),
            mock.patch.object(grid.checks, "revision", return_value="a" * 40),
            mock.patch.object(grid.checks, "connection", return_value=["ssh"]),
            mock.patch.object(grid.checks, "read_line", return_value="prepared"),
            mock.patch.object(grid.checks.shutil, "copyfileobj"),
            mock.patch.object(grid.subprocess, "Popen") as spawn,
        ):
            proc = spawn.return_value
            proc.stdin.write.side_effect = len
            proc.stdout.close.side_effect = OSError()
            proc.wait.return_value = 17
            with self.assertRaises(SystemExit) as result:
                grid.checks.attempt(check, float("inf"), lambda: True)
            self.assertEqual(result.exception.code, 17)

    def test_invalid_config_cannot_launch(self):
        for bad in (
            {"command": "echo bad"},
            {"cwd": ".", "command": ["whoami"]},
            {"host": "-Ffile"},
            {"mem": -1},
            {"lane": "bad lane"},
            {"accept": 1},
        ):
            self.settings.write_text(
                json.dumps(
                    {
                        "web": {
                            "cwd": str(self.root),
                            "command": [sys.executable, "-c", "raise AssertionError"],
                            **bad,
                        }
                    }
                )
            )
            self.cli("check", "web", code=2)
        self.assertFalse(self.state.exists())

    def test_native_capacity_readings(self):
        with mock.patch.dict(os.environ, self.env, clear=True):
            del os.environ["VAPOR_GRID_SQUEEZE"], os.environ["VAPOR_GRID_LOAD"]
            self.assertTrue(0 <= grid.squeeze() <= 1)
            self.assertGreaterEqual(grid.backlog(), 0)


# Replace only SSH. The peer has a different home, queue, command, and checkout.
CLIENT = """
import os,sys
sys.path.insert(0, sys.argv[1])
import grid
grid.POLL=0.02
grid.checks.connection=lambda host: [sys.executable, "-ISB", "-c", sys.argv[2], sys.argv[1], sys.argv[3]]
if sys.argv[4]=="lost":
    def lost(source, destination):
        # Fail delivery after the command produced its output. Waiting for
        # EOF also keeps Windows from removing a live process's directory.
        output=source.read()
        if output.strip()!=b"peer hello":
            sys.exit(24)
        raise BrokenPipeError
    grid.checks.shutil.copyfileobj=lost
sys.exit(grid.main(["check","suite"]))
"""
PEER = """
import os,sys
from pathlib import Path
home=Path(sys.argv[2])
os.environ.update(HOME=str(home),USERPROFILE=str(home),VAPOR_GRID_STATE=str(home/"peer-state"),
                  VAPOR_GRID_LOAD="0",VAPOR_GRID_SQUEEZE="0")
os.chdir(home)
sys.path.insert(0,sys.argv[1])
import grid
sys.exit(grid.main(["_peer"]))
"""


class Handoff(unittest.TestCase):
    setUp = Portable.setUp

    def git(self, *args):
        subprocess.run(
            ["git", *args],
            cwd=self.root,
            env=self.env,
            check=True,
            capture_output=True,
            timeout=10,
        )

    def prepare(self):
        self.peer = self.root / "peer"
        self.peer.mkdir()
        repo = self.root / "web"
        self.git("init", "-q", "web")
        (repo / "example.txt").write_text("hello")
        self.git("-C", "web", "add", ".")
        self.git(
            "-C",
            "web",
            "-c",
            "user.name=Demo",
            "-c",
            "user.email=demo@example.org",
            "commit",
            "--no-gpg-sign",
            "-qm",
            "sample",
        )
        self.git("clone", "-q", "--no-local", "web", "peer/web")
        self.settings.write_text(
            json.dumps(
                {
                    "suite": {
                        "cwd": "~/web",
                        "command": [sys.executable, "-c", "print('local')"],
                        "host": "builder",
                    }
                }
            )
        )
        self.remote = self.peer / ".config/vapor-grid/checks.json"
        self.remote.parent.mkdir(mode=0o700, parents=True)
        self.remote.write_text(
            json.dumps(
                {
                    "suite": {
                        "cwd": "~/web",
                        "accept": True,
                        "command": [
                            sys.executable,
                            "-c",
                            "from pathlib import Path; print('peer',Path('example.txt').read_text()); raise SystemExit(17)",
                        ],
                    }
                }
            )
        )

    def run_client(self, mode="normal", **extra):
        return subprocess.run(
            [
                sys.executable,
                "-ISB",
                "-c",
                CLIENT,
                str(HERE),
                PEER,
                str(self.peer),
                mode,
            ],
            env={
                **self.env,
                "VAPOR_GRID_LOAD": "3",
                "VAPOR_GRID_MAX_WAIT": "10",
                **extra,
            },
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=25,
        )

    def test_cross_checkout_and_local_preference(self):
        self.prepare()
        local = self.run_client(VAPOR_GRID_LOAD="0")
        self.assertEqual(
            (local.returncode, local.stdout.strip()), (0, "local"), local.stderr
        )
        self.assertFalse((self.peer / "peer-state").exists())
        remote = self.run_client()
        self.assertEqual(
            (remote.returncode, remote.stdout.strip()),
            (17, "peer hello"),
            remote.stderr,
        )
        self.assertEqual(remote.stderr.count("starting check suite on builder"), 1)
        self.assertNotIn("example.txt", (self.state / "log.jsonl").read_text())

    def test_named_peer_can_use_its_own_output_while_local_output_is_busy(self):
        self.prepare()
        config = json.loads(self.settings.read_text())
        config["suite"]["command"] = [
            str(self.root / "swift"), "test", "--scratch-path", "out"
        ]
        self.settings.write_text(json.dumps(config))
        self.state.mkdir(mode=0o700)
        path = self.state / "state.json"
        active = dict(
            pid=os.getpid(), start=0, key=f"swift:{self.root / 'web/out'}", mem=1
        )
        path.write_text(json.dumps(dict(running=[active], waiting=[])))
        result = self.run_client(VAPOR_GRID_LOAD="0")
        self.assertEqual(
            (result.returncode, result.stdout.strip()), (17, "peer hello"), result.stderr
        )
        local, remote = json.loads(path.read_bytes())["running"]
        self.assertEqual(local, active)
        self.assertEqual((remote["where"], remote["key"]), ("remote", "lane:suite"))
        self.assertIsNone(remote.get("output"))

    def test_no_local_replay_after_lost_output(self):
        self.prepare()
        result = self.run_client(mode="lost")
        self.assertEqual(result.returncode, 255, result.stderr)
        self.assertIn("remote outcome unknown", result.stderr)
        self.assertNotIn("local", result.stdout)

    def test_refuse_dirty_unapproved_changed_or_disabled(self):
        self.prepare()
        self.assert_refused(VAPOR_GRID_LOCAL="1")
        for side in (self.root, self.peer):
            extra = side / "web/untracked"
            extra.write_text("new file")
            self.assert_refused()
            extra.unlink()
        (self.root / "web/example.txt").write_text("edited")
        self.assert_refused()
        self.git("-C", "web", "restore", "example.txt")
        self.remote.write_text(self.remote.read_text().replace("true", "false"))
        self.assert_refused()
        self.remote.write_text(self.remote.read_text().replace("false", "true"))
        self.git(
            "-C",
            "peer/web",
            "-c",
            "user.name=Demo",
            "-c",
            "user.email=demo@example.org",
            "commit",
            "--no-gpg-sign",
            "-qm",
            "new",
            "--allow-empty",
        )
        self.assert_refused()

    def assert_refused(self, **env):
        result = self.run_client(VAPOR_GRID_MAX_WAIT="0.7", **env)
        self.assertEqual(result.returncode, 75, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertFalse((self.peer / "peer-state").exists())

    def test_no_start_without_final_confirmation(self):
        self.prepare()
        config = json.loads(self.remote.read_text())
        config["suite"]["command"] = [
            str(self.peer / "cargo"), "clean", "--target-dir", "out"
        ]
        self.remote.write_text(json.dumps(config))
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], env=self.env, cwd=self.root / "web", text=True
        ).strip()
        result = subprocess.run(
            [sys.executable, "-ISB", "-c", PEER, str(HERE), str(self.peer)],
            input=f"grid1 suite {revision}\nstop\n",
            env=self.env,
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout.strip(), "prepared")
        job, = json.loads((self.peer / "peer-state/state.json").read_bytes())["running"]
        self.assertEqual(job["key"], "lane:suite")
        self.assertEqual(job.get("output"), f"cargo:{self.peer / 'web/out'}:*")

    def test_linux_birth_uses_the_last_parenthesis(self):
        fields = [b"S"] + [b"0"] * 18 + [b"137", b"6"]
        self.assertEqual(
            grid.native.linux_birth(b"73 (weird ) name) " + b" ".join(fields)), 137
        )
        fields[0] = b"Z"
        self.assertIsNone(grid.native.linux_birth(b"73 (work) " + b" ".join(fields)))

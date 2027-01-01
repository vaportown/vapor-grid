"""Run against the shipping native executable, with no Vapor installation."""
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import test_portable as old

BINARY = str(Path(sys.argv.pop(1)).resolve())
LEGACY = old.CLI
old.CLI = [BINARY]


class Native(unittest.TestCase):
    setUp = old.Portable.setUp
    cli = old.Portable.cli
    git = old.Handoff.git
    prepare = old.Handoff.prepare
    test_argv = old.Portable.test_arbitrary_command_arguments_and_exit
    test_lane = old.Portable.test_busy_lane_and_nested_call_across_processes
    test_errors = old.Portable.test_missing_executable_and_bad_options
    test_windows = old.Portable.test_native_batch_launcher
    test_named = old.Portable.test_named_check_runs_from_its_folder_without_git
    test_visible = old.Portable.test_incoming_check_is_visible
    test_permissions = old.Portable.test_unconfigured_group_writable_parent
    test_invalid = old.Portable.test_invalid_config_cannot_launch

    def test_idle_queue_displays_zero_reserved(self):
        status = self.cli("status").stdout
        self.assertIn("0 of ", status)
        self.assertNotIn("-0 of ", status)

    def test_run_lane_preserves_existing_names(self):
        for name in [".build", "_render", "-job"]:
            self.cli("run", "--lane", name, "--", sys.executable, "-c", "pass")
        self.cli("save", ".build", "--", sys.executable, code=2)
        self.cli("save", "valid", "--lane", "_render", "--", sys.executable, code=2)

    def test_save_and_repeat(self):
        spec = ["save", "test", "--mem", "1", "--", sys.executable, "-c", "print(42)"]
        self.cli(*spec)
        self.cli(*spec)
        self.cli(*spec, "extra", code=2)
        self.cli("save", "other", "--", sys.executable)
        self.assertEqual(self.cli("check", "test").stdout.strip(), "42")
        self.assertIn("other", self.cli("check").stdout)
        self.cli("setup", "-Ffake", code=2)
        self.cli("setup", "builder", VAPOR_GRID_LOCAL="1", code=2)
        self.cli("connect", "bad/host", "id", "--", sys.executable, code=2)
        self.cli("allow", "web", "--", sys.executable, code=2)
        self.assertEqual(set(json.loads(self.settings.read_text())), {"test", "other"})

    def test_disk_and_host_limits(self):
        command = ["run", "--", sys.executable, "-c", "print('started')"]
        config = self.settings.with_name("config.json")
        for invalid in [{"disk_per_job_gib":1}, {"disk_reserve_gib":-1},
                        {"remote_slots":{"-bad":1}}, {"remote_slots":{"worker":0}},
                        {"remote_slots":{"worker":33}}]:
            config.write_text(json.dumps(invalid))
            self.assertEqual(self.cli(*command, code=2).stdout, "")
        config.write_text(json.dumps({"disk_reserve_gib":0,"disk_per_job_gib":4294967295}))
        denied = self.cli(*command, code=75)
        self.assertIn("disk space", denied.stderr)
        self.assertEqual(denied.stdout, "")
        config.write_text(json.dumps({"disk_reserve_gib":0,"remote_slots":{"worker":2}}))
        self.assertEqual(self.cli(*command).stdout.strip(), "started")

    def test_upgrade_running_and_waiting(self):
        for holder, waiter in [(LEGACY, [BINARY]), ([BINARY], LEGACY)]:
            job = ["run", "--lane", "web", "--", sys.executable, "-c"]
            with subprocess.Popen(
                [*holder, *job, "print('ready', flush=True); input()"],
                env=self.env, cwd=self.root, stdin=-1, stdout=-1, text=True,
            ) as proc:
                try:
                    self.assertEqual(proc.stdout.readline().strip(), "ready")
                    result = subprocess.run(
                        [*waiter, *job, "print('wrong')"],
                        env=self.env, cwd=self.root, capture_output=True, timeout=10,
                    )
                    self.assertEqual(result.returncode, 75, result.stderr)
                    self.assertEqual(result.stdout, b"")
                finally:
                    proc.communicate("\n", timeout=10)
        self.assertIn("No running", self.cli("jobs").stdout)

    @unittest.skipIf(os.name == "nt", "the fake Cargo executable uses a POSIX shell")
    def test_native_named_clean_blocks_python_wrapper(self):
        self.named_clean([BINARY], LEGACY)

    @unittest.skipIf(os.name == "nt", "the fake Cargo executable uses a POSIX shell")
    def test_python_named_clean_blocks_native_run(self):
        self.named_clean(LEGACY, [BINARY])

    def named_clean(self, owner, waiter):
        cargo = self.root / "cargo"
        cargo.write_text('#!/bin/sh\necho "$1"\nif [ "$1" = clean ]; then read ack; fi\n')
        cargo.chmod(0o700)
        folder = str(self.root / "target")
        self.cli("save", "tidy", "--", str(cargo), "clean", "--target-dir", folder)
        with subprocess.Popen(
            [*owner, "check", "tidy"], cwd=self.root, env=self.env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        ) as holder:
            try:
                self.assertEqual(holder.stdout.readline().strip(), "clean")
                path = self.state / "state.json"
                running = json.loads(path.read_bytes())["running"]
                self.assertEqual(running[0]["key"], "lane:tidy")
                args = ["check", "--target-dir", folder, "--profile", "custom"]
                wrap = (["_wrap", "cargo", str(cargo), "--"] if waiter == LEGACY
                        else ["run", "--", str(cargo)])
                attempt = subprocess.run(
                    [*waiter, *wrap, *args],
                    cwd=self.root, env=self.env, capture_output=True, text=True, timeout=10,
                )
                self.assertEqual((attempt.returncode, attempt.stdout), (75, ""), attempt.stderr)
                self.assertEqual(running[0]["output"], f"cargo:{folder}:*")
                after, = json.loads(path.read_bytes())["running"]
                # Re-encoding a fractional Unix timestamp can round its last digit.
                self.assertAlmostEqual(after.pop("since"), running[0].pop("since"), delta=1e-6)
                self.assertEqual(after, running[0])
                # An explicit run lane keeps its documented override.
                explicit = subprocess.run(
                    [*waiter, "run", "--lane", "other", "--", str(cargo), *args],
                    cwd=self.root, env=self.env, capture_output=True, text=True, timeout=10,
                )
                self.assertEqual((explicit.returncode, explicit.stdout), (0, "check\n"), explicit.stderr)
            finally:
                holder.communicate("\n", timeout=10)
        self.assertEqual(holder.returncode, 0)

    def test_server(self):
        self.prepare()
        cwd = self.peer / "web"
        env = dict(self.env, HOME=str(self.peer), USERPROFILE=str(self.peer))
        allowed = [BINARY, "allow", "foo", "--mem", "0.1", "--", sys.executable,
                   "-c", "print('remote'); raise SystemExit(17)"]
        for _ in range(2):
            subprocess.run(allowed, cwd=cwd, env=env, timeout=10, check=True)
        rev = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=cwd, env=env, text=True).strip()
        hello = f"grid1 foo {rev}\n"
        def run(request, code, out, **extra):
            result = subprocess.run(
                [BINARY, "_peer"], input=request, env={**env, **extra},
                cwd=self.peer, capture_output=True, timeout=20, text=True,
            )
            self.assertEqual((result.returncode, result.stdout.strip()), (code, out), result.stderr)

        run(hello + "stop\n", 1, "prepared")
        run(hello, 2, "prepared")
        run(hello + "go\n", 75, "busy", VAPOR_GRID_POOL_GB="0.01")
        run(hello + "go\n", 75, "busy", VAPOR_GRID_LOAD="3")
        run(hello + "go\n", 1, "inputs", GIT_DIR=str(cwd / ".git"))
        run(hello.replace("foo", "other") + "go\n", 1, "inputs")
        run(hello.replace(rev, "0" * 40) + "go\n", 1, "inputs")
        run(hello.replace(rev, rev + " extra") + "go\n", 2, "")
        run(hello + "go\n", 17, "prepared\nremote")
        for change in [self.remote, cwd / "untracked"]:
            with subprocess.Popen([BINARY, "_peer"], env=env, cwd=cwd, stdin=-1,
                                  stdout=-1, stderr=-1, text=True) as peer:
                peer.stdin.write(hello)
                peer.stdin.flush()
                self.assertEqual(peer.stdout.readline().strip(), "prepared")
                old_bytes = change.read_bytes() if change.exists() else None
                change.write_text("{}")
                out, err = peer.communicate("go\n", timeout=10)
                self.assertEqual(peer.returncode, 2, (out, err))
                self.assertNotIn("remote", out)
                if old_bytes is None:
                    change.unlink()
                else:
                    change.write_bytes(old_bytes)


if __name__ == "__main__":
    unittest.main(verbosity=2)

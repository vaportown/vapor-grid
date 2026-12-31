"""Placement regressions. All launches use disposable synthetic inputs."""

import hashlib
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
    def test_cargo_test_pretty_suffix(self):
        args = ["test", "--locked", "-p", "sample", "--lib", "module::case_"]
        pretty = ["--", "--format", "pretty"]
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertTrue(p.eligible("cargo", args + pretty))
            for invalid in (
                args + ["--format", "pretty"],
                args + ["--format", "pretty", "--"],
                args + ["--", "--format"],
                args + ["--", "--format=pretty"],
                args + ["--", "--format", "json"],
                args + ["--", "--format", "terse"],
                args + ["--", "--format", "../pretty"],
                args + ["--", "--format", "pretty", "--ignored"],
                args + ["--", "--format", "pretty", "--format", "pretty"],
                args + ["--"] + pretty,
                args + ["--target-dir", "other"] + pretty,
                args + ["--jobs"] + pretty,
            ):
                with self.subTest(invalid=invalid):
                    self.assertFalse(p.eligible("cargo", invalid))
            for tool, action in (
                ("cargo", "clippy"), ("cargo", "check"), ("cargo", "build"),
                ("swift", "test"), ("swift", "build"),
            ):
                with self.subTest(tool=tool, action=action):
                    self.assertFalse(p.eligible(tool, [action] + pretty, verify=True))
            os.environ["RUST_TEST_THREADS"] = "0"
            self.assertFalse(p.eligible("cargo", args + pretty))

    def test_cargo_overrides_stay_local(self):
        for name, value in (
            ("CARGO_BUILD_JOBS", "0"),
            ("CARGO_BUILD_JOBS", "5"),
            ("CARGO_BUILD_JOBS", "invalid"),
            ("CARGO_TERM_COLOR", "off"),
            ("CARGO_TERM_COLOR", ""),
            ("CARGO_BUILD_TARGET_DIR", "other"),
            ("CARGO_NET_OFFLINE", "true"),
            ("CARGO_PROFILE_DEV_OPT_LEVEL", "invalid"),
            ("RUSTDOC", "other"),
            ("RUSTDOC_TEST_BUILDER", "other"),
            ("RUST_TEST_THREADS", "0"),
            ("RUST_TEST_NOCAPTURE", "1"),
            ("RUSTC_LOG", "trace"),
            ("RUSTUP_HOME", "other"),
            ("CLIPPY_CONF_DIR", "other"),
            ("CC", "other"),
        ):
            with (
                self.subTest(name=name, value=value),
                mock.patch.dict(os.environ, {name: value}, clear=True),
            ):
                self.assertFalse(p.eligible("cargo", ["test"]))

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
if os.environ['CASE']!='compile':
    grid.placement.worker.versions=lambda tool:['fixture']
    grid.placement.worker.PATH=os.environ['PATH']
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
        self.tools = self.home / "tools"
        self.tools.mkdir()
        for tool in ("rustc", "rustdoc", "cargo-clippy", "clippy-driver"):
            (self.tools / tool).touch(mode=0o755)
        self.compile_path = w.PATH
        self.enterContext(mock.patch.object(w, "PATH", f"{self.tools}:/usr/bin:/bin"))
        self.env = dict(
            PATH=w.PATH,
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
        if case == "compile":
            kw["PATH"] = self.compile_path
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

    def add_input(self, name, content=b"example"):
        target = self.repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        self.git("add", "--", name)
        return hashlib.sha256(content).hexdigest()

    def approve_inputs(self, inputs, *, tools=("cargo",), root=None):
        entry = dict(tools=tools, cargo_inputs_sha256=inputs)
        config = dict(host="builder", projects={str(root or self.repo): entry})
        self.config.write_text(json.dumps(config))

    def cargo_snapshot(self):
        with mock.patch.dict(os.environ, self.env, clear=True):
            return p.snapshot(self.repo, "cargo")

    def test_pretty_arguments_keep_their_project_approval_and_pin(self):
        args = [
            "test", "--locked", "-p", "sample", "--lib", "module::case_",
            "--", "--format", "pretty",
        ]
        pins = {".vapor/checks.json": self.add_input(".vapor/checks.json", b"{}")}
        self.approve_inputs(pins)
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            mock.patch.object(Path, "cwd", return_value=self.repo),
        ):
            target = p.project("cargo", args)
            self.assertIsNotNone(target)
            _, folder, plan = target
            self.assertEqual((folder, plan["args"]), (self.repo, args))
            self.assertEqual(p.settings()[2][folder], pins)
            self.config.unlink()
            self.assertIsNone(p.project("cargo", args))

    def test_cargo_defaults_preserve_user_limits_and_cli_priority(self):
        with (
            mock.patch.dict(os.environ, {
                **self.env, "CARGO_BUILD_JOBS": "2", "CARGO_TERM_COLOR": "never"
            }, clear=True),
            mock.patch.object(Path, "cwd", return_value=self.repo),
        ):
            args = ["test", "--", "--color", "auto"]
            plan = p.project("cargo", args)[2]
            self.assertEqual(plan["args"], [
                "test", "--locked", "--jobs=2", "--color=never", "--", "--color", "auto"
            ])
            for jobs in (["--jobs", "3"], ["--jobs=3"], ["-j3"], ["-j", "3"]):
                args = ["test", "--locked", *jobs, "--color=always"]
                self.assertEqual(p.project("cargo", args)[2]["args"], args)

    def test_cargo_inherited_configuration_and_shadow_tools_stay_local(self):
        # Keep HOME outside the checkout's ancestry to exercise both search paths.
        home = self.home / "different"
        config = home / ".config/vapor-grid/remote.json"
        config.parent.mkdir(parents=True)
        config.write_bytes(self.config.read_bytes())
        (home / ".cargo").mkdir()
        start = self.repo / "src"
        with (
            mock.patch.dict(os.environ, {**self.env, "HOME": str(home)}, clear=True),
            mock.patch.object(Path, "cwd", return_value=start),
        ):
            self.assertIsNotNone(p.project("cargo", ["test"]))
            for base in (start, self.repo, self.repo.parent, home):
                folder = base / ".cargo"
                folder.mkdir(exist_ok=True)
                for name in ("config", "config.toml"):
                    with self.subTest(base=base, name=name):
                        path = folder / name
                        path.touch()
                        self.assertIsNone(p.project("cargo", ["test"]))
                        path.unlink()
                        path.symlink_to("absent")
                        self.assertIsNone(p.project("cargo", ["test"]))
                        path.unlink()
                folder.rmdir()
                folder.symlink_to("absent")
                self.assertIsNone(p.project("cargo", ["test"]))
                folder.unlink()
            self.assertIsNotNone(p.project("cargo", ["test"]))
            (home / "rustc").touch(mode=0o755)
            os.environ["PATH"] = str(home) + os.pathsep + self.env["PATH"]
            self.assertIsNone(p.project("cargo", ["test"]))

    def test_clippy_can_be_overridden_outside_path(self):
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            mock.patch.object(Path, "cwd", return_value=self.repo),
        ):
            self.assertIsNotNone(p.project("cargo", ["clippy"]))
            custom = self.home / ".cargo/bin/cargo-clippy"
            custom.parent.mkdir(parents=True)
            custom.touch(mode=0o755)
            self.assertIsNone(p.project("cargo", ["clippy"]))
            self.assertIsNotNone(p.project("cargo", ["check"]))

    def test_missing_local_tools_do_not_gain_a_passing_result(self):
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            mock.patch.object(Path, "cwd", return_value=self.repo),
            mock.patch.object(w, "PATH", str(self.tools)),
        ):
            (self.tools / "cargo-clippy").unlink()
            self.assertIsNone(p.project("cargo", ["clippy"]))
            self.assertIsNotNone(p.project("cargo", ["test"]))
            (self.tools / "rustdoc").unlink()
            self.assertIsNone(p.project("cargo", ["test"]))

    def test_cargo_rechecks_local_inputs_before_upload_and_start(self):
        plan = dict(cwd=".", tool="cargo", args=["test", "--locked"])
        target = ("builder", self.repo, plan)
        config = self.repo.parent / ".cargo/config"
        config.parent.mkdir()
        original = p.read_reply
        for when in ("ready", "upload", "prepared"):
            for change in ("config", "environment"):
                commit = mock.Mock(return_value=True)

                def reply(proc, until):
                    result = original(proc, until)
                    if result == when:
                        if change == "config":
                            config.touch()
                        else:
                            os.environ["RUST_TEST_THREADS"] = "0"
                    return result

                with (
                    self.subTest(when=when, change=change),
                    mock.patch.dict(os.environ, {**self.env, "CASE": "exit"}, clear=True),
                    mock.patch.object(p, "command", return_value=[
                        sys.executable, "-ISBu", "-c", WORKER, str(HERE)
                    ]),
                    mock.patch.object(w, "versions", return_value=["fixture"]),
                    mock.patch.object(p, "read_reply", side_effect=reply),
                    mock.patch.object(p, "upload", wraps=p.upload) as upload,
                ):
                    self.assertEqual(
                        p.attempt(target, time.monotonic() + 10, commit), "inputs"
                    )
                    self.assertEqual(upload.call_count, ("ready", "upload", "prepared").index(when))
                    commit.assert_not_called()
                    self.assertFalse(self.marker.exists())
                    self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])
                config.unlink(missing_ok=True)

    def test_receiving_mac_settings_decline_without_retry(self):
        receiver = self.home / "receiver"
        (receiver / ".cargo").mkdir(parents=True)
        config = receiver / ".cargo/config.toml"
        plan = dict(cwd=".", tool="cargo", args=["check", "--locked"])
        target = ("builder", self.repo, plan)
        command = [
            sys.executable, "-ISBu", "-c",
            "import os,sys; os.environ['HOME']=sys.argv[2]\n" + WORKER,
            str(HERE), str(receiver),
        ]
        original = p.read_reply
        for when in ("ready", "upload"):
            def reply(proc, until):
                result = original(proc, until)
                if result == when:
                    config.touch()
                return result

            with (
                self.subTest(when=when),
                mock.patch.dict(os.environ, {**self.env, "CASE": "exit"}, clear=True),
                mock.patch.object(p, "command", return_value=command),
                mock.patch.object(w, "versions", return_value=["fixture"]),
                mock.patch.object(p, "read_reply", side_effect=reply),
                mock.patch.object(p, "upload", wraps=p.upload) as upload,
            ):
                commit = mock.Mock(return_value=True)
                self.assertEqual(
                    p.attempt(target, time.monotonic() + 10, commit), "toolchain"
                )
                self.assertEqual(upload.call_count, 1 if when == "ready" else 2)
                commit.assert_not_called()
                self.assertFalse((receiver / "started").exists())
                self.assertEqual(list((receiver / "tmp").glob("vapor-grid-*")), [])
            config.unlink(missing_ok=True)

    def test_omitted_inputs_decline_before_transfer(self):
        self.add_input("docs/guide.md")
        self.add_input("docs/unrelated.md")
        with zipfile.ZipFile(io.BytesIO(self.cargo_snapshot())) as archive:
            self.assertNotIn("docs/guide.md", archive.namelist())
        for expression in [
            'include_str!("../docs/guide.md")',
            'include_bytes ! [r#"../docs/guide.md"#,]',
            'include! {"../missing.rs"}',
            'include_str!("/etc/example")',
            'include_bytes!("../../outside")',
            'include_str!(concat!("..", "/docs/guide.md"))',
            'include_str! /* comment */ ("../docs/guide.md")',
        ]:
            with self.subTest(expression=expression):
                (self.repo / "src/lib.rs").write_text(expression)
                with self.assertRaises(ValueError):
                    self.cargo_snapshot()

    def test_cargo_paths_require_the_referenced_files(self):
        self.add_input("other/Cargo.toml", b'[package]\nname="other"\n')
        self.add_input("other/src/lib.rs")
        manifest = self.repo / "Cargo.toml"
        package = manifest.read_text()
        for suffix in (
            '[dependencies]\nother = {path = "other"}',
            '[target.macos.dev-dependencies]\nother = {path = "other"}',
            '[patch.crates-io]\nother = {path = "other"}',
            '[workspace]\nmembers = ["other"]',
            '[workspace]\nmembers = ["oth*"]',
            '[lib]\npath = "other/src/lib.rs"',
            'build = "other/build.rs"',
        ):
            with self.subTest(suffix=suffix):
                manifest.write_text(package + suffix)
                with self.assertRaises(ValueError):
                    self.cargo_snapshot()
        manifest.write_text(package + '[lib]\npath = "src/lib.rs"')
        self.cargo_snapshot()
        self.add_input("crates/member/Cargo.toml", b'[package]\nname="member"\n')
        self.add_input("crates/member/src/lib.rs", b"")
        manifest.write_text(package + '[workspace]\nmembers = ["crates/*"]')
        self.cargo_snapshot()
        (self.repo / "crates/member/src/lib.rs").unlink()
        with self.assertRaises(ValueError):
            self.cargo_snapshot()

    def test_reviewed_inputs_preview_and_scope(self):
        pins = {
            ".vapor/checks.json": self.add_input(".vapor/checks.json", b"{}"),
            "docs/guide.md": self.add_input("docs/guide.md"),
        }
        self.add_input("docs/unrelated.md")
        (self.repo / "src/lib.rs").write_text(
            'const DATA: &str = include_str!("../.vapor/checks.json");\n'
            'const GUIDE: &[u8] = include_bytes!(r#"../docs/guide.md"#);\n'
        )
        self.approve_inputs(pins, root=self.home / "different")
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        self.approve_inputs(pins)
        with zipfile.ZipFile(io.BytesIO(self.cargo_snapshot())) as archive:
            self.assertEqual(archive.read(".vapor/checks.json"), b"{}")
            self.assertEqual(archive.read("docs/guide.md"), b"example")
            self.assertNotIn("docs/unrelated.md", archive.namelist())
        preview = subprocess.run(
            [sys.executable, "-ISB", str(HERE / "grid.py"), "files", "cargo"],
            cwd=self.repo,
            capture_output=True,
            text=True,
            env=self.env,
            timeout=5,
            check=True,
        )
        self.assertEqual(
            [json.loads(name) for name in preview.stdout.splitlines()], archive.namelist()
        )

    def test_reviewed_inputs_require_safe_exact_names_and_digests(self):
        digest = "0" * 64
        for name in (
            "../docs/data.json", "/docs/data.json", "docs/./data.json",
            "docs//data.json", "docs/../data.json", "docs\\data.json",
            "docs/*.md", "docs/data\n.json", "docs/credentials.json",
            "docs/.env", "docs/auth.json", "docs/token.json", ".ssh/data.json",
            ".vapor/other.json", "docs/passwords.txt", "docs/secret.key.der",
            "docs/a.pem", "docs/keys.txt", "docs/data.log", ".git/config",
            "data/chain.pem.txt", "data/id_ecdsa.json",
        ):
            with (
                self.subTest(name=name),
                mock.patch.dict(os.environ, self.env, clear=True),
            ):
                self.approve_inputs({name: digest})
                with self.assertRaises(ValueError):
                    p.remote_config()
        for inputs in (
            [], None, {"docs/data.json": None}, {"docs/data.json": "a" * 63},
            {"docs/data.json": "z" * 64},
            {"docs/data.json": digest, "Docs/Data.json": digest},
        ):
            with (
                self.subTest(inputs=inputs),
                mock.patch.dict(os.environ, self.env, clear=True),
            ):
                self.approve_inputs(inputs)
                with self.assertRaises(ValueError):
                    p.remote_config()
        self.approve_inputs({"docs/data.json": digest}, tools=["swift"])
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            self.assertRaises(ValueError),
        ):
            p.remote_config()

    def test_reviewed_inputs_reject_aliases_and_duplicate_keys(self):
        for paths in (
            ["src/Foo.rs", "src/foo.rs"],
            ["src/é.rs", "src/e\u0301.rs"],
            ["data/table.txt", "data/table.txt/x"],
            ["data/table.txt/x", "Data/TABLE.TXT"],
        ):
            with self.subTest(paths=paths), self.assertRaises(ValueError):
                p.check_collisions(paths)
        self.approve_inputs({"docs/data.txt": "0" * 64})
        self.config.write_text(self.config.read_text().replace(
            '"docs/data.txt":', '"docs/data.txt": "' + "a" * 64 + '", "docs/data.txt":'
        ))
        with (
            mock.patch.dict(os.environ, self.env, clear=True),
            self.assertRaises(ValueError),
        ):
            p.remote_config()

    def test_reviewed_inputs_must_match_index_and_working_file(self):
        name = "docs/table.txt"
        path = self.repo / name
        digest = self.add_input(name)
        self.approve_inputs({name: digest})
        self.cargo_snapshot()
        path.write_bytes(b"edited")
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        self.approve_inputs({name: hashlib.sha256(b"edited").hexdigest()})
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        self.approve_inputs({name: digest})
        path.write_bytes(b"example")
        os.link(path, self.home / "alias")
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        (self.home / "alias").unlink()
        path.chmod(0o1644)
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        path.chmod(0o755)
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        self.git("update-index", "--chmod=+x", name)
        path.chmod(0o644)
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        self.git("update-index", "--chmod=-x", name)
        path.unlink()
        with self.assertRaises(ValueError):
            self.cargo_snapshot()
        path.symlink_to("../Cargo.lock")
        with self.assertRaises((OSError, ValueError)):
            self.cargo_snapshot()
        path.unlink()
        self.git("rm", "--cached", "-q", name)
        self.add_input(".gitignore", b"docs/\n")
        path.write_bytes(b"example")
        with self.assertRaises(ValueError):
            self.cargo_snapshot()

    def test_reviewed_inputs_recheck_before_start_and_clean_up(self):
        name = "docs/table.txt"
        digest = self.add_input(name)
        plan = dict(cwd=".", tool="cargo", args=["test", "--locked"])
        target = ("builder", self.repo, plan)
        original = p.read_reply
        for case in ("edited", "revoked", "interrupted"):
            self.approve_inputs({name: digest})
            (self.repo / name).write_bytes(b"example")
            commit = mock.Mock(return_value=True)

            def reply(proc, until):
                result = original(proc, until)
                if result == "prepared":
                    if case == "interrupted":
                        raise KeyboardInterrupt
                    if case == "edited":
                        (self.repo / name).write_bytes(b"edited")
                    else:
                        self.config.unlink()
                return result

            with (
                self.subTest(case=case),
                mock.patch.dict(os.environ, {**self.env, "CASE": "exit"}, clear=True),
                mock.patch.object(p, "command", return_value=[
                    sys.executable, "-ISBu", "-c", WORKER, str(HERE)
                ]),
                mock.patch.object(w, "versions", return_value=["fixture"]),
                mock.patch.object(p, "read_reply", side_effect=reply),
            ):
                if case == "interrupted":
                    with self.assertRaises(KeyboardInterrupt):
                        p.attempt(target, time.monotonic() + 10, commit)
                else:
                    result = p.attempt(target, time.monotonic() + 10, commit)
                    self.assertIn(result, ("inputs", "changed"))
                commit.assert_not_called()
                self.assertFalse(self.marker.exists())
                self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])

    def test_working_copy_and_untracked_files(self):
        (self.repo / "src/lib.rs").write_text("new version")
        with mock.patch.dict(os.environ, self.env, clear=True), mock.patch.object(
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
        self.approve_inputs({
            ".vapor/checks.json": self.add_input(".vapor/checks.json", b"{}"),
            "docs/guide.md": self.add_input("docs/guide.md"),
        })
        (self.repo / "src/lib.rs").write_text(
            '#[test] fn remote() {\n'
            '    assert_eq!(include_str!("../.vapor/checks.json"), "{}");\n'
            '    assert_eq!(include_bytes!(r#"../docs/guide.md"#), b"example");\n'
            '}\n'
        )
        out, err = self.finish(self.start("compile", "test", "--offline", limit=25), 0)
        self.assertIn("starting on the remote Mac", err)
        self.assertIn("1 passed", out)
        self.assertFalse((self.repo / "target").exists())

    def test_swift_package_runs_in_worker_and_cleans_up(self):
        # The worker uses the system toolchain, without the caller's DEVELOPER_DIR.
        if not Path("/usr/bin/xcrun").exists() or subprocess.run(
            ["/usr/bin/xcrun", "--find", "xctest"],
            env={"PATH": self.compile_path, "HOME": str(self.home)},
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


class Receiver(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve() / "machines/login"
        (self.home / "tmp").mkdir(parents=True)
        self.alias = self.home.parents[1] / "alias"
        self.alias.symlink_to(self.home)
        self.started = self.home / "started"

    def worker(self, tool="cargo"):
        proc = subprocess.Popen(
            [sys.executable, "-ISBu", "-c", WORKER, str(HERE)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            env=dict(HOME=str(self.alias), PATH=w.PATH, CASE="exit"),
        )

        def cleanup():
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)

        self.addCleanup(cleanup)
        self.assertEqual(p.read_reply(proc, time.monotonic() + 5), "ready")
        plan = dict(tool=tool, cwd="nested", args=["test"], versions=["fixture"])
        p.upload(proc, json.dumps(plan).encode(), time.monotonic() + 5)
        return proc

    def source(self, proc, extra=None):
        data = io.BytesIO()
        with zipfile.ZipFile(data, "w") as archive:
            for name in ["nested/lib.rs", *([extra] if extra else [])]:
                entry = zipfile.ZipInfo(name)
                entry.external_attr = 0o100644 << 16
                archive.writestr(entry, b"")
        p.upload(proc, data.getvalue(), time.monotonic() + 5)
        return p.read_reply(proc, time.monotonic() + 5)

    def declined(self, proc, status=0):
        self.assertEqual(proc.wait(timeout=5), status)
        self.assertFalse(self.started.exists())
        self.assertEqual(list((self.home / "tmp").glob("vapor-grid-*")), [])

    def test_receiver_declines_inherited_config_before_source(self):
        for base in (self.home, self.home / "tmp", self.home.parent):
            folder = base / ".cargo"
            folder.mkdir()
            for name in ("config", "config.toml"):
                with self.subTest(base=base, name=name):
                    path = folder / name
                    if name == "config":
                        path.touch()
                    else:
                        path.symlink_to("missing")
                    proc = self.worker()
                    reply = p.read_reply(proc, time.monotonic() + 5)
                    path.unlink()
                    self.assertEqual(reply, "toolchain")
                    self.declined(proc)
            folder.rmdir()
            folder.symlink_to("missing")
            proc = self.worker()
            self.assertEqual(p.read_reply(proc, time.monotonic() + 5), "toolchain")
            self.declined(proc)
            folder.unlink()

    def test_receiver_rechecks_ancestors_and_working_directory(self):
        folder = self.home / ".cargo"
        folder.mkdir()
        path = folder / "config.toml"
        for when in ("upload", "source", "prepared"):
            with self.subTest(when=when):
                proc = self.worker()
                self.assertEqual(p.read_reply(proc, time.monotonic() + 5), "upload")
                if when == "upload":
                    path.touch()
                extra = "nested/.cargo/config" if when == "source" else None
                reply = self.source(proc, extra)
                if when == "prepared":
                    self.assertEqual(reply, "prepared")
                    path.touch()
                    proc.stdin.write(b"go\n")
                    self.declined(proc, 125)
                else:
                    self.assertEqual(reply, "toolchain")
                    self.declined(proc)
                path.unlink(missing_ok=True)

    def test_receiver_cargo_config_does_not_block_swift(self):
        folder = self.home / ".cargo"
        folder.mkdir()
        (folder / "config.toml").touch()
        proc = self.worker("swift")
        self.assertEqual(p.read_reply(proc, time.monotonic() + 5), "upload")
        self.assertEqual(self.source(proc), "prepared")
        proc.stdin.write(b"go\n")
        self.assertEqual(proc.wait(timeout=5), 17)
        self.assertEqual(self.started.read_text(), "swift test\n")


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

"""Exercise the Actions reader with a disposable checkout and a local gh fixture."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BIN = Path(sys.argv.pop(1)).resolve()
ARGS = ["actions", "sample/tools", "ci.yml", "81", "2"]

GH = r"""#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

root = Path(__file__).parent
calls = root / "calls"
case = os.environ["SCENARIO"]
assert sys.argv[1:6] == ["api", "--hostname", "github.com", "--method", "GET"]
assert sys.argv[6:-1] in ([], ["--include"])
assert sys.stdin.read() == ""
assert os.environ.get("GH_PROMPT_DISABLED") == "1"
for key in ("GH_HOST", "GH_REPO", "GH_DEBUG", "GH_PATH", "GH_EXTENSION", "GH_CONFIG_DIR"):
    assert key not in os.environ
url = sys.argv[-1]
prefix = "repos/sample/tools"
with calls.open("a") as f:
    print(url, file=f)
if case in ("failed-read", "signed-out", "cancelled"):
    print("fixture-detail", file=sys.stderr)
    sys.exit({"failed-read": 1, "signed-out": 4, "cancelled": 2}[case])
if case == "malformed":
    print('{"id":"fixture-detail"}')
    sys.exit()
if case == "oversize":
    print(" " * (4 * 1024 * 1024 + 1))
    sys.exit()
repo = dict(id=82, full_name="Sample/Tools")
workflow = dict(id=83, path=".github/workflows/ci.yml")
sha = os.environ["FIXTURE_SHA"]
run = prefix + "/actions/runs/81"
if url == prefix:
    result = repo
elif url == prefix + "/actions/workflows/ci.yml/runs?event=push&head_sha=" + sha + "&per_page=2":
    active = dict(id=81, event="push", run_attempt=2, workflow_id=83, path=workflow["path"],
                  status="in_progress", conclusion=None, head_sha=sha, repository=repo, head_repository=repo)
    if case in ("nearly-finished", "paced"):
        import datetime
        instant = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=9)
        active.update(run_started_at=instant.strftime("%Y-%m-%dT%H:%M:%SZ"))
    if case == "completed":
        active.update(status="completed",conclusion="success")
    if case == "foreign":
        active["head_repository"] = dict(repo, id=123)
    if case == "wrong-candidate":
        active["path"] = ".github/workflows/other.yml"
    if case == "ambiguous-push":
        result = dict(total_count=2,workflow_runs=[active,dict(active,id=82)])
    else:
        result = dict(total_count=1,workflow_runs=[active])
elif url == prefix + "/actions/workflows/ci.yml":
    result = workflow
elif url == run:
    result = dict(id=81, event="push", run_attempt=2, workflow_id=83, path=workflow["path"],
                  status="completed", conclusion="success", head_sha=sha,
                  repository=repo, head_repository=repo)
    if case == "nearly-finished":
        result.update(run_started_at="2026-12-31T23:57:02Z",updated_at="2027-01-01T00:06:12Z")
    if case in ("pending", "exhausted"):
        result.update(status="queued", conclusion=None)
    if case == "cancel-watch":
        result.update(status="queued", conclusion=None)
        (root / "observer-pid").write_text(str(os.getppid()))
        (root / "observed").touch()
    if case == "superseded" and calls.read_text().splitlines().count(run) > 1:
        result["run_attempt"] = 3
    if case.startswith("late-"):
        if (root / "local-finished").exists():
            if case == "late-superseded":
                result["run_attempt"] = 3
            if case == "late-failure":
                sys.exit(1)
            if case == "late-repository":
                result["repository"] = result["head_repository"] = dict(repo, id=999)
            if case == "late-origin":
                path = root / "project/.git/config"
                path.write_text(path.read_text().replace("sample/tools.git", "other/tools.git"))
        elif calls.read_text().splitlines().count(run) == 2:
            # The observer made its last GET. The sibling now finishes, so
            # only the parent's subsequent GET can see the changed attempt.
            (root / "observed").touch()
    if case == "pull":
        result["event"] = "pull_request"
    if case == "wrong-repo":
        result["head_repository"] = dict(repo, id=999)
    if case == "wrong-sha":
        result["head_sha"] = "f" * 40
    if case == "wrong-workflow":
        result["workflow_id"] = 123
elif url.startswith(run + "/attempts/2/jobs?per_page=100&page="):
    page = int(url.split("=")[-1])
    def job(i):
        return dict(id=i, run_id=81, run_attempt=2, head_sha=sha, name=f"test ({i})",
                    status="completed", conclusion="success")
    count = 101 if case == "two-pages" else 2
    result = dict(total_count=count, jobs=[job(i) for i in range(100 * (page-1) + 1,
                                                                 min(count, 100 * page) + 1)])
    if case == "skipped":
        result["jobs"][1]["conclusion"] = "skipped"
    if case == "ambiguous":
        result["jobs"][1]["name"] = "test (1)"
    if case == "incomplete":
        result["total_count"] += 1
    if case == "edited":
        (root / "project" / "untracked").touch()
    if case == "origin-changed":
        path = root / "project/.git/config"
        path.write_text(path.read_text().replace("sample/tools.git", "other/tools.git"))
else:
    raise AssertionError("unexpected API call")
if "--include" in sys.argv:
    import time
    print("HTTP/2.0 200 OK")
    print("X-Fixture: fixture-detail")
    if case != "no-counters":
        left = {"paced": 30, "exhausted": 7}.get(case, 4000)
        print("X-RateLimit-Remaining:", left)
        print("X-RateLimit-Reset:", int(time.time()) + 3600)
        if case == "bad-limit":
            print("x-ratelimit-remaining: 10")
    print()
print(json.dumps(result))
"""


@unittest.skipIf(os.name == "nt", "the gh fixture uses a POSIX executable script")
class Actions(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name).resolve()
        self.project = root / "project"
        self.project.mkdir()
        self.calls = root / "calls"
        self.env = dict(
            PATH=str(root) + os.pathsep + os.environ["PATH"],
            HOME=str(root),
            VAPOR_GRID_MAX_WAIT="0",
            GH_PATH="ignored",
            GH_HOST="other.invalid",
            GH_REPO="other/tools",
            GH_DEBUG="api",
            GH_EXTENSION="1",
            GH_CONFIG_DIR=str(self.project),
        )
        gh = root / "gh"
        gh.write_text(GH)
        gh.chmod(0o700)
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.com")
        self.git("remote", "add", "origin", "git@github.com:sample/tools.git")
        workflow = self.project / ".github/workflows/ci.yml"
        workflow.parent.mkdir(parents=True)
        workflow.write_text("name: CI\n")
        self.git("add", ".github")
        self.git("commit", "-qm", "fixture")
        self.env["FIXTURE_SHA"] = self.git("rev-parse", "HEAD").strip()

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.project, env=self.env, text=True, timeout=10
        )

    def cli(self, case, *jobs, success=False, **extra):
        result = subprocess.run(
            [BIN, *ARGS, *jobs],
            env={**self.env, "SCENARIO": case, **extra},
            cwd=self.project,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode == 0, success, (case, result))
        self.assertNotIn("fixture-detail", result.stdout + result.stderr)
        if not success:
            self.assertEqual(result.stdout, "")
        return result

    def test_exact_attempt_and_job_names(self):
        result = self.cli("two-pages", "test (101)", success=True)
        self.assertIn(self.env["FIXTURE_SHA"], result.stdout)
        self.assertEqual(
            self.calls.read_text().splitlines(),
            [
                "repos/sample/tools",
                "repos/sample/tools/actions/workflows/ci.yml",
                "repos/sample/tools/actions/runs/81",
                "repos/sample/tools/actions/runs/81/attempts/2/jobs?per_page=100&page=1",
                "repos/sample/tools/actions/runs/81/attempts/2/jobs?per_page=100&page=2",
                "repos/sample/tools/actions/runs/81",
            ],
        )
        self.cli("whole", success=True)
        self.cli("skipped", "test (1)", success=True)
        self.cli("skipped", "test (2)")

    def test_batch_only_joins_one_active_push_and_independent_work_continues(self):
        home = self.project.parent
        cfg = home / ".config/vapor-grid"
        cfg.mkdir(mode=0o700, parents=True)
        local = home / "local"
        checks = {
            k: dict(
                cwd=str(self.project),
                mem=0.1,
                command=[sys.executable, "-c", f"print('{k}',file=open({str(local)!r},'a'))"],
            )
            for k in ["covered", "manual"]
        }
        (cfg / "checks.json").write_text(json.dumps(checks))
        policy = dict(repo="sample/tools", workflow="ci.yml", checks={"covered": ["test (2)"]})
        jobs = [dict(check=k) for k in checks]

        def call(case, expected=0, action="batch", **changes):
            if local.exists():
                local.unlink()
            if self.calls.exists():
                self.calls.unlink()
            (cfg / "batches.json").write_text(
                json.dumps({"suite": dict(jobs=jobs, actions=policy)})
            )
            env = dict(
                self.env,
                SCENARIO=case,
                VAPOR_GRID_STATE=str(home / "queue"),
                VAPOR_GRID_LOAD="0",
                VAPOR_GRID_SQUEEZE="0",
                VAPOR_GRID_MAX_WAIT="6",
            )
            res = subprocess.run(
                [BIN, action, "suite"],
                cwd=home,
                env={**env, **changes},
                text=True,
                capture_output=True,
                timeout=24,
            )
            self.assertEqual(res.returncode, expected, (case, res))
            self.assertNotIn("fixture-detail", res.stdout + res.stderr)
            return sorted(local.read_text().splitlines()) if local.exists() else []

        self.assertEqual(call("whole", action="plan"), [])
        self.assertFalse(self.calls.exists())
        self.assertEqual(call("whole"), ["manual"])
        events = json.loads((home / "queue/history.json").read_bytes())
        self.assertEqual([e["actions"] for e in events if "actions" in e], [[81, 2]])
        self.assertEqual(call("skipped", 2), ["manual"])
        self.assertEqual(call("foreign", 2), [])
        for case in ("cancelled", "wrong-candidate", "malformed", "oversize"):
            self.assertEqual(call(case, 2), [])
        for case in ("signed-out", "failed-read"):
            self.assertEqual(call(case), ["covered", "manual"])
        tools = home / "without-gh"
        tools.mkdir()
        (tools / "git").symlink_to(shutil.which("git"))
        self.assertEqual(call("whole", PATH=str(tools)), ["covered", "manual"])
        self.assertFalse(self.calls.exists())
        self.assertEqual(call("completed"), ["covered", "manual"])
        self.assertEqual(call("ambiguous-push"), ["covered", "manual"])
        self.assertEqual(call("whole", VAPOR_GRID_LOCAL="1"), ["covered", "manual"])
        self.assertFalse(self.calls.exists())
        for update in ({"cases": ["a"]}, {"needs": ["manual"]}):
            jobs[0] = dict(check="covered", **update)
            self.assertEqual(call("whole", 2), [])
            self.assertFalse(self.calls.exists())
        self.cli("whole", "missing")
        self.cli("ambiguous", "test (1)")

    def test_estimate_compares_remaining_work_and_keeps_the_whole_gate(self):
        home = self.project.parent
        cfg = home / ".config/vapor-grid"
        cfg.mkdir(mode=0o700, parents=True)
        local = home / "ran"
        checks = {
            k: dict(cwd=str(self.project), mem=0.1, command=[
                sys.executable, "-c", f"print('{k}',file=open({str(local)!r},'a'))"
            ]) for k in ("covered", "manual")
        }
        (cfg / "checks.json").write_text(json.dumps(checks))
        policy = dict(repo="sample/tools", workflow="ci.yml", workflow_ms=600000,
                      checks={"covered": ["test (2)"]})
        batch = dict(jobs=[dict(check=k, on=dict(local=ms))
                           for k, ms in (("covered", 120000), ("manual", 30000))],
                     actions=policy)
        queue = home / "queue"

        def call(scenario="whole", action="batch", code=0, **settings):
            (cfg / "batches.json").write_text(json.dumps({"suite": batch}))
            self.calls.unlink(missing_ok=True)
            local.unlink(missing_ok=True)
            env = dict(self.env, SCENARIO=scenario, VAPOR_GRID_LOAD="0",
                       VAPOR_GRID_SQUEEZE="0", VAPOR_GRID_MAX_WAIT="800",
                       VAPOR_GRID_STATE=str(queue))
            proc = subprocess.run([BIN, action, "suite"], cwd=home, env={**env, **settings},
                                  capture_output=True, text=True, timeout=25)
            self.assertEqual(proc.returncode, code, proc.stderr)
            if action == "plan":
                self.assertFalse(self.calls.exists())
                return json.loads(proc.stdout).get("comparison")
            return sorted(local.read_text().splitlines()) if local.exists() else []

        preview = call(action="plan")
        self.assertEqual(preview["direct_ms"], 150000)
        self.assertEqual(preview["with_actions_ms"], 600000)
        self.assertFalse(preview["join"])
        self.assertIsNone(call(action="plan", VAPOR_GRID_LOCAL="1"))
        self.assertIsNone(call(action="plan", VAPOR_GRID_MAX_WAIT="0"))
        blocked = call(action="plan", VAPOR_GRID_SQUEEZE="1")
        self.assertIsNone(blocked["direct_ms"])
        self.assertIsNone(blocked["with_actions_ms"])
        self.assertTrue(blocked["join"])
        self.assertEqual(call(), ["covered", "manual"])
        self.assertEqual(len(self.calls.read_text().splitlines()), 1)
        # A normal poll could catch this run in 60 seconds. With 30 reads
        # for the next hour, the first scheduled poll exceeds 150 seconds.
        self.assertEqual(call("paced"), ["covered", "manual"])
        self.assertEqual(len(self.calls.read_text().splitlines()), 1)
        self.assertEqual(call("nearly-finished"), ["manual"])
        history = queue / "history.json"
        original = history.read_bytes()
        observed = [e for e in json.loads(original) if "actions" in e]
        self.assertEqual([(e["workflow_ms"], e["actions"]) for e in observed], [(550000, [81, 2])])

        def duration(run, ms, attempt=2, **extra):
            return dict(observed[0], actions=[run, attempt], workflow_ms=ms, **extra)

        ignored = [
            duration(100, 2000, recipe="other"),
            duration(101, 2000, outcome="failed", code=1),
            duration(102, 2000, timestamp_ms=0),
            duration(103, 2000, timestamp_ms=2**60),
            duration(104, 86400001),
            duration(105, 0),
            duration(106, None),
        ]
        # Repeated jobs from one workflow must not overweight that attempt.
        samples = [duration(81, 550000)] * 9 + [duration(82, 180000)]
        history.write_text(json.dumps(samples + ignored))
        self.assertEqual(call(action="plan")["workflow_ms"], 600000)
        samples.append(duration(82, 110000, attempt=3))
        history.write_text(json.dumps(samples + ignored))
        self.assertEqual(call(action="plan")["workflow_ms"], 180000)
        newest = [duration(200 + i, 30000 + i * 1000) for i in range(9)]
        history.write_text(json.dumps(samples + newest + ignored))
        learned = call(action="plan")
        self.assertEqual(learned["workflow_ms"], 34000)
        self.assertEqual(learned["with_actions_ms"], 40000)
        self.assertTrue(learned["join"])

        # The active run has lasted nine minutes. Four earlier attempts ran
        # longer. Their upper median leaves 110 seconds of a 150-second batch.
        lengths = [80000, 120000, 210000, 300000, 470000, 600000, 620000, 650000, 740000]
        rows = [duration(301 + i, ms) for i, ms in enumerate(lengths)]
        history.write_text(json.dumps(rows + ignored))
        self.assertEqual(call(action="plan")["workflow_ms"], 470000)
        self.assertEqual(call("nearly-finished"), ["manual"])
        # Repeated records of one long attempt cannot supply a third example.
        history.write_text(json.dumps(rows[:5] + [rows[6]] * 4 + [rows[8]] + ignored))
        self.assertEqual(call("nearly-finished"), ["covered", "manual"])

        # A fresh checkout can start with measured durations in any order.
        history.write_text("[]")
        policy["workflow_ms"] = lengths[::-1]
        self.assertEqual(call(action="plan")["workflow_ms"], 470000)
        self.assertEqual(call("nearly-finished"), ["manual"])
        history.write_text("[]")
        self.assertEqual(call("nearly-finished", VAPOR_GRID_MAX_WAIT="20"), ["covered", "manual"])
        policy["workflow_ms"] = 600000
        history.write_bytes(original)
        self.assertEqual(call("nearly-finished", VAPOR_GRID_MAX_WAIT="1"), ["covered", "manual"])
        self.assertEqual(call("nearly-finished", VAPOR_GRID_LOCAL="1"), ["covered", "manual"])
        self.assertFalse(self.calls.exists())
        # Unmapped work can mask an entire workflow wait. Prefer a tie on CI.
        batch["jobs"][1]["on"]["local"] = 700000
        self.assertTrue(call(action="plan")["join"])
        self.assertEqual(call("skipped", code=2), ["manual"])
        self.assertEqual(call("foreign", code=2), [])
        for value in (0, -1, 86400001, "600000", True, [], [1, 2], [1] * 10,
                      [1, 0, 3], [1, 2, 86400001], [1, 2, None], [1, [], 3], [1, True, 3]):
            policy["workflow_ms"] = value
            with self.subTest(value=value):
                self.assertEqual(call(code=2), [])
                self.assertFalse(self.calls.exists())

    def test_join_rechecks_current_attempt_after_local_sibling(self):
        home = self.project.parent
        cfg = home / ".config/vapor-grid"
        cfg.mkdir(mode=0o700, parents=True)
        sibling = """
import time
from pathlib import Path
root = Path.home()
until = time.monotonic() + 12
while not (root / "observed").exists():
    if time.monotonic() >= until:
        raise SystemExit(42)
    time.sleep(.01)
(root / "local-finished").touch()
if (root / "observer-pid").exists():
    raise SystemExit(47)
"""
        checks = {
            name: dict(cwd=str(self.project), mem=0.1, command=[sys.executable, "-c", script])
            for name, script in [("covered", "raise SystemExit(43)"), ("manual", sibling)]
        }
        policy = dict(repo="sample/tools", workflow="ci.yml", checks={"covered": ["test (2)"]})
        batch = dict(jobs=[dict(check=name) for name in checks], actions=policy)
        (cfg / "checks.json").write_text(json.dumps(checks))
        (cfg / "batches.json").write_text(json.dumps({"suite": batch}))
        for case in (
            "cancel-watch",
            "late-superseded",
            "late-failure",
            "late-repository",
            "late-origin",
        ):
            with self.subTest(case=case):
                pid = home / "observer-pid"
                for path in (self.calls, home / "observed", home / "local-finished", pid):
                    path.unlink(missing_ok=True)
                state = home / case
                result = subprocess.run(
                    [BIN, "batch", "suite"],
                    cwd=home,
                    env=dict(
                        self.env,
                        SCENARIO=case,
                        VAPOR_GRID_STATE=str(state),
                        VAPOR_GRID_LOAD="0",
                        VAPOR_GRID_SQUEEZE="0",
                        VAPOR_GRID_MAX_WAIT="6",
                    ),
                    text=True,
                    capture_output=True,
                    timeout=24,
                )
                self.assertTrue((home / "local-finished").exists(), result)
                if case == "cancel-watch":
                    self.assertEqual(result.returncode, 1, result)
                    with self.assertRaises(ProcessLookupError):
                        os.kill(int(pid.read_text()), 0)
                    continue
                self.assertEqual(result.returncode, 2, result)
                self.assertNotIn("Verified", result.stdout)
                events = json.loads((state / "history.json").read_bytes())
                self.assertEqual(
                    [(e["check"], e["outcome"]) for e in events], [("manual", "passed")]
                )
                self.assertEqual(
                    self.calls.read_text().splitlines().count("repos/sample/tools/actions/runs/81"),
                    3,
                )

    def test_incomplete_or_uncertain_results_cannot_pass(self):
        for case in (
            "failed-read",
            "malformed",
            "oversize",
            "incomplete",
            "superseded",
            "wrong-sha",
            "wrong-workflow",
            "wrong-repo",
            "pull",
            "skipped",
        ):
            with self.subTest(case=case):
                self.cli(case)
        self.assertEqual(self.cli("pending").returncode, 75)

    def test_keep_enough_reads_to_verify_the_attempt(self):
        result = self.cli("exhausted", VAPOR_GRID_MAX_WAIT="6")
        self.assertEqual(result.returncode, 75)
        calls = self.calls.read_text().splitlines()
        self.assertEqual(calls.count("repos/sample/tools/actions/runs/81"), 1)
        self.assertFalse(any("/jobs?" in path for path in calls))
        self.assertIn("read", result.stderr)
        self.cli("no-counters", success=True)
        self.cli("bad-limit")

    def test_local_only_and_other_origins_never_contact_github(self):
        self.cli("whole", VAPOR_GRID_LOCAL="1")
        self.cli("whole", GIT_DIR=str(self.project / ".git"))
        self.git("remote", "set-url", "origin", "https://github.com.invalid/sample/tools")
        self.cli("whole")
        self.assertFalse(self.calls.exists())

    def test_edited_checkout_and_changed_origin(self):
        self.cli("edited")
        (self.project / "untracked").unlink()
        self.cli("origin-changed")


if __name__ == "__main__":
    unittest.main(verbosity=2)

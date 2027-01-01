"""Distribute reproducible scheduler scenarios over the Linux build jobs."""

import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile

# Estimates scale with the number of checks in a generated graph.
CASES = {f"graph-{seed}": 4 + seed % 12 for seed in range(24)}
HOSTS = ("local", "east", "west")


def inventory():
    rev = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    run = os.environ.get("GITHUB_RUN_ID", "local")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    print(
        json.dumps(
            {
                "revision": rev,
                "context": f"linux-{run}-{attempt}",
                "cases": [{"id": case, "ms": n * 10} for case, n in CASES.items()],
            },
            separators=(",", ":"),
        )
    )


def capacity(events, limit):
    active = 0
    for _, delta in sorted(events):
        active += delta
        assert 0 <= active <= limit
    assert active == 0


def exercise(binary, name):
    rng = random.Random(name)
    root = Path.cwd()
    slots = {"local": 2, "east": 2, "west": 1}
    checks, jobs = {}, {}
    for i in range(CASES[name]):
        check = f"check-{i}"
        checks[check] = dict(
            command=[sys.executable, "-V"], cwd=str(root), mem=0.01, lane=f"lane-{rng.randrange(5)}"
        )
        needs = rng.sample(list(jobs), min(i, rng.randrange(3)))
        hosts = rng.sample(HOSTS, rng.randrange(1, len(HOSTS) + 1))
        jobs[check] = dict(check=check, needs=needs, on={h: rng.randrange(1, 1000) for h in hosts})
    used = {h for j in jobs.values() for h in j["on"]}
    policy = dict(jobs=list(jobs.values()), slots={h: slots[h] for h in used})
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / ".config/vapor-grid"
        folder.mkdir(parents=True, mode=0o700)
        (folder / "checks.json").write_text(json.dumps(checks))
        (folder / "batches.json").write_text(json.dumps({"graph": policy}))
        (folder / "config.json").write_text(json.dumps({"remote_slots": {"east": 2}}))
        for load in ("0", "3"):
            env = dict(
                PATH=os.environ["PATH"],
                HOME=tmp,
                USERPROFILE=tmp,
                VAPOR_GRID_STATE=str(Path(tmp) / "queue"),
                VAPOR_GRID_MAX_WAIT="20",
                VAPOR_GRID_SQUEEZE="0",
                VAPOR_GRID_LOAD=load,
            )
            result = json.loads(
                subprocess.check_output([binary, "plan", "graph"], env=env, timeout=15)
            )
            reachable = set()
            for key, job in jobs.items():
                up = any(host != "local" or load == "0" for host in job["on"])
                if up and reachable.issuperset(job["needs"]):
                    reachable.add(key)
            finish, events = {}, {}
            starts = [step["start_ms"] for step in result["steps"]]
            assert starts == sorted(starts)
            for step in result["steps"]:
                key, host = step["check"], step["target"]
                start, end = step["start_ms"], step["finish_ms"]
                assert key in reachable and key not in finish
                assert host != "local" or load == "0"
                assert end - start == jobs[key]["on"][host]
                assert all(finish[dep] <= start for dep in jobs[key]["needs"])
                finish[key] = end
                for resource in [host, checks[key]["lane"]]:
                    events.setdefault(resource, []).extend([(start, 1), (end, -1)])
            assert set(finish) == reachable
            assert result["complete"] == (len(finish) == len(jobs))
            for resource, rows in events.items():
                capacity(rows, slots.get(resource, 1))
    print("grid-case ok", name, flush=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["inventory"]:
        inventory()
    else:
        binary, *cases = sys.argv[1:]
        assert cases
        for case in cases:
            exercise(binary, case)

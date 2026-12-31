#!/opt/homebrew/bin/python3 -ISB
"""vapor-grid: a memory-aware queue for commands across terminals.

Each command waits for its estimated memory to fit and keeps its terminal.
A reservation follows the process until it exits, including after a crash.
If a job is blocked at its deadline, it returns EX_TEMPFAIL without launching.
"""

import contextlib
import ctypes
import errno
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

# The shims run Python in isolated mode. Import only from this installation.
if __package__:
    from . import checks, native, placement
else:
    sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
    import checks
    import native
    import placement

HOME = os.path.expanduser("~")
CONFIG = os.path.join(HOME, ".config/vapor-grid")
STATE = os.environ.get("VAPOR_GRID_STATE") or native.state_directory()
TEMPFAIL = 75
SOFT, HARD = (0.25, 0.40) if native.MAC else (0.80, 0.90)
POLL, NOTE_EVERY, BACKFILL = 1.5, 60, 180


def config():
    try:
        with open(os.path.join(CONFIG, "config.json")) as f:
            c = json.load(f)
    except FileNotFoundError:
        c = {}
    settings = {
        "pool_gb": float(os.environ.get("VAPOR_GRID_POOL_GB") or c.get("pool_gb", 20)),
        "max_wait": float(
            os.environ.get("VAPOR_GRID_MAX_WAIT") or c.get("max_wait", 900)
        ),
    }
    if (
        not all(map(math.isfinite, settings.values()))
        or settings["pool_gb"] <= 0
        or settings["max_wait"] < 0
    ):
        raise ValueError("invalid memory pool or timeout")
    return settings


def sysctl(name):
    v, n = ctypes.c_uint64(0), ctypes.c_size_t(8)
    if ctypes.CDLL(None).sysctlbyname(
        name, ctypes.byref(v), ctypes.byref(n), None, ctypes.c_size_t(0)
    ):
        return None
    return v.value


def squeeze():
    """Share of RAM spent holding compressed memory. macOS can report normal
    memory pressure while thrashing, so its own pressure level is not used."""
    if os.environ.get("VAPOR_GRID_SQUEEZE"):
        return float(os.environ["VAPOR_GRID_SQUEEZE"])
    if not native.MAC:
        return native.memory_used()
    ram = sysctl(b"hw.memsize")
    if not ram:
        return None
    compressed = sysctl(b"vm.compressor_bytes_used")
    if compressed is None:
        # Sandboxed launches can read the VM statistics but not this sysctl.
        try:
            text = subprocess.check_output(
                ["/usr/bin/vm_stat"],
                text=True,
                timeout=2,
                stderr=subprocess.DEVNULL,
                env={"LC_ALL": "C"},
            )
            size = re.search(r"page size of (\d+) bytes", text)
            count = re.search(r"^Pages occupied by compressor:\s+(\d+)\.", text, re.M)
            if not size or not count or not int(size[1]):
                return None
            compressed = int(size[1]) * int(count[1])
        except (OSError, ValueError, subprocess.SubprocessError):
            return None
    return compressed / ram if 0 <= compressed <= ram else None


def backlog():
    """Require both a recent and a sustained CPU backlog before throttling."""
    if "VAPOR_GRID_LOAD" in os.environ:
        return float(os.environ["VAPOR_GRID_LOAD"])
    try:
        if native.WINDOWS:
            return native.windows_cpu()
        return min(os.getloadavg()[:2]) / (os.cpu_count() or 1)
    except OSError:
        return None


def budget(q, load):
    full = config()["pool_gb"]
    if q is None or load is None or q > HARD or load >= 2:
        return full * 0.3
    if q > SOFT or load >= (0.95 if native.WINDOWS else 1):
        return full * 0.6
    return full


def pool_now():
    """The full pool normally, 60% when memory is tight, 30% when critical."""
    return budget(squeeze(), backlog())


def started(pid):
    """Start time, 0 when it cannot be read, None when the process is gone."""
    if not native.MAC:
        return native.started(pid)
    try:
        os.kill(pid, 0)
    except OSError as e:
        if e.errno == errno.ESRCH:
            return None
    buf = ctypes.create_string_buffer(136)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.proc_pidinfo(pid, 3, ctypes.c_uint64(0), buf, 136) != 136:
        # ESRCH here means a zombie: dead, but not yet collected by its parent.
        return None if ctypes.get_errno() == errno.ESRCH else 0
    if int.from_bytes(buf[4:8], "little") == 5:  # zombie
        return None
    return int.from_bytes(buf[120:128], "little") * 1000000 + int.from_bytes(
        buf[128:136], "little"
    )


def alive(job):
    s = started(job["pid"])
    return s is not None and (s == 0 or not job["start"] or s == job["start"])


@contextlib.contextmanager
def state():
    native.private_directory(STATE)
    fd = os.open(
        os.path.join(STATE, "lock"), os.O_CREAT | os.O_RDWR | native.NOFOLLOW, 0o600
    )
    try:
        native.lock(fd)
        path = os.path.join(STATE, "state.json")
        try:
            with open(path) as f:
                s = json.load(f)
            s = {"running": list(s["running"]), "waiting": list(s["waiting"])}
        except FileNotFoundError:
            s = {"running": [], "waiting": []}
        for k in s:
            s[k] = [j for j in s[k] if alive(j)]
        yield s
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(s, f)
        os.replace(tmp, path)
    finally:
        os.close(fd)


class Reservations:
    def __init__(self, running):
        self.exact = set()
        self.targets = set()
        self.whole = set()
        for job in running:
            self.reserve(job["key"], job.get("output"))

    def reserve(self, key, output=None):
        # A named check keeps its lane and its output. Reserve both
        # even when one is busy, so a later waiter cannot jump the queue.
        lane_free = self.reserve_key(key)
        output_free = self.reserve_key(output)
        return lane_free and output_free

    def reserve_key(self, key):
        """Return whether the lane was free. Blocked waiters also keep their place."""
        if not key:
            return True
        free = key not in self.exact
        self.exact.add(key)
        if not key.startswith("cargo:"):
            return free
        target, _, profile = key.rpartition(":")
        unused = target not in self.targets
        self.targets.add(target)
        if profile == "*":
            self.whole.add(target)
            return unused
        return free and target not in self.whole


def may_start(s, pid, pool, now):
    """A job that fits may pass one in another lane that does not,
    until the blocked job has waited BACKFILL seconds."""
    used = sum(j["mem"] for j in s["running"])
    busy = any(j.get("where") != "remote" for j in s["running"])
    reservations = Reservations(s["running"])
    for j in s["waiting"]:
        if not reservations.reserve(j["key"], j.get("output")):
            if j["pid"] == pid:
                return False
            continue
        fits = not busy or used + j["mem"] <= pool
        if j["pid"] == pid:
            return fits
        if fits:
            used, busy = used + j["mem"], True
        elif now - j["since"] > BACKFILL:
            return False
    return False


def opt(args, *names):
    for i, a in enumerate(args):
        if a == "--":
            break
        for n in names:
            if a == n and i + 1 < len(args):
                return args[i + 1]
            if n.startswith("--") and a.startswith(n + "="):
                return a[len(n) + 1 :]
            if (
                not n.startswith("--")
                and len(n) == 2
                and re.fullmatch(re.escape(n) + r"=?\d+", a)
            ):
                return a[2:].lstrip("=")
    return None


def jobs_of(args, env=None):
    try:
        n = int(
            opt(args, "--jobs", "-j") or (env and os.environ.get(env)) or os.cpu_count()
        )
    except ValueError:
        n = os.cpu_count()
    return n if n > 0 else max(1, os.cpu_count() + n)


def cargo_root(start):
    d, found = os.path.realpath(start), None
    while True:
        m = os.path.join(d, "Cargo.toml")
        if os.path.exists(m):
            found = found or d
            with open(m, errors="replace") as f:
                if re.search(r"^\s*\[workspace", f.read(), re.M):
                    return d
        if os.path.dirname(d) == d:
            return found or os.path.realpath(start)
        d = os.path.dirname(d)


def cargo_args(args):
    """Expand short Cargo options and leave the program's arguments alone."""
    action, options = None, []
    words = iter(args)
    for word in words:
        if word == "--":
            break
        if word in (
            "--config", "--color", "--manifest-path", "--message-format",
            "--package", "--bin", "--example", "--features", "--jobs",
            "--profile", "--target", "--target-dir",
        ):
            options.extend((word, next(words, "")))
        elif word.startswith("--"):
            options.append(word)
        elif word.startswith("-") and word != "-":
            # Only switches without a value can precede -r. In -qFr, r is a feature.
            for i, flag in enumerate(word[1:], 1):
                if flag == "r":
                    options.append("--release")
                elif flag in "CZmpFj":
                    tail = word[i + 1:]
                    name = "--manifest-path" if flag == "m" else "-" + flag
                    options.extend((name, tail.removeprefix("=") if tail else next(words, "")))
                    break
                elif flag not in "qvn":
                    break
        elif action is None:
            if not word.startswith("+"):
                action = word
        elif action in ("run", "r"):
            # A test filter, in contrast, does not end Cargo options.
            break
    return action, options


def cargo_target(args, cwd, root):
    target = opt(args, "--target-dir")
    if target:
        return cwd / target
    if opt(args, "--config") is not None:
        # A command-line override can itself name another configuration file.
        return None
    target = os.environ.get("CARGO_TARGET_DIR") or os.environ.get(
        "CARGO_BUILD_TARGET_DIR"
    )
    if target:
        return cwd / target

    import tomllib

    # Cargo starts its search at the invocation directory, even with
    # --manifest-path. A relative value is based above the .cargo directory.
    for base in (cwd, *cwd.parents):
        folder = base / ".cargo"
        path = folder / "config"
        if not path.exists():
            path = folder / "config.toml"
        if not path.exists():
            continue
        if not path.is_file() or path.is_symlink() or folder.is_symlink():
            return None
        try:
            with path.open("rb") as file:
                config = tomllib.load(file)
        except (OSError, ValueError, RecursionError):
            return None
        build = config.get("build", {})
        if "include" in config or not isinstance(build, dict):
            return None
        if "target-dir" in build:
            target = build["target-dir"]
            return base / target if isinstance(target, str) and target else None
    return Path(root) / "target"


def cargo_key(args, action, cwd, root):
    if action == "install":
        return None
    target = cargo_target(args, cwd, root)
    if target is None:
        say(
            "cannot resolve Cargo target directory. Use vapor-grid run --lane NAME -- cargo … for shared outputs."
        )
        return None
    profile = opt(args, "--profile")
    if profile is None:
        if action == "bench" or "--release" in args:
            profile = "release"
        else:
            profile = "*" if action == "clean" else "dev"
    profile = {"test": "dev", "debug": "dev", "bench": "release"}.get(profile, profile)
    return f"cargo:{os.path.realpath(target)}:{profile}"


def describe(tool, args, *, lane=None):
    """Return (memory in GB, exclusive folder key, label) for a wrapped tool."""
    cwd = os.getcwd()
    if tool == "cargo":
        action, args = cargo_args(args)
        light = action in ("check", "c", "clippy")
        mem = min(6.0, 1.5 + 0.75 * jobs_of(args, "CARGO_BUILD_JOBS")) * (
            0.6 if light else 1
        )
        start = (Path(cwd) / (opt(args, "-C") or ".")).resolve()
        man = opt(args, "--manifest-path")
        root = cargo_root((start / man).parent if man else start)
        key = None if lane else cargo_key(args, action, start, root)
        return round(mem, 1), key, f"cargo in {root}"
    if tool == "swift":
        mem = min(6.0, 1.5 + 0.75 * jobs_of(args))
        start = Path(opt(args, "--package-path") or cwd).resolve()
        pkg = next(
            (p for p in (start, *start.parents) if (p / "Package.swift").is_file()),
            start,
        )
        build = opt(args, "--scratch-path", "--build-path") or os.path.join(
            pkg, ".build"
        )
        return round(mem, 1), "swift:" + os.path.realpath(build), f"swift in {pkg}"
    if tool == "xcodebuild":
        derived = opt(args, "-derivedDataPath") or cwd
        return 6.0, "xcodebuild:" + os.path.realpath(derived), f"xcodebuild in {cwd}"
    return 2.0, None, f"{tool} in {cwd}"


def describe_command(command, *, lane=None):
    tool = os.path.basename(command[0])
    if native.WINDOWS:
        tool = tool.lower().removesuffix(".exe")
    return describe(tool, command[1:], lane=lane)


def say(t):
    try:
        print("vapor-grid: " + t, file=sys.stderr, flush=True)
    except OSError:
        pass


def log(**kw):
    p = os.path.join(STATE, "log.jsonl")
    try:
        if os.path.exists(p) and os.path.getsize(p) > 2_000_000:
            os.replace(p, p + ".1")
        with open(p, "a") as f:
            f.write(json.dumps({"t": round(time.time()), **kw}) + "\n")
    except OSError:
        pass


def blocked(pressure, load):
    if (
        load is None
        or pressure is None
        or not math.isfinite(load)
        or load < 0
        or not 0 <= pressure <= 1
    ):
        return "local capacity unknown"
    if load >= 2:
        return f"local load per core {load:.1f}"
    if pressure > HARD:
        if not native.MAC:
            return f"available memory {1 - pressure:.0%}"
        return f"compressed memory {pressure:.0%}"
    return None


def same_key(s, pid, key, *, remote=False):
    reservations = Reservations(s["running"])
    for j in s["waiting"]:
        if j["pid"] == pid:
            # The receiver reserves its own output. The lane spans both hosts.
            return not reservations.reserve(key, None if remote else j.get("output"))
        reservations.reserve(j["key"], j.get("output"))
    return bool(key)


@contextlib.contextmanager
def peer_slot():
    # A slow or blocked SSH connection must never hold the queue lock.
    path = os.path.join(STATE, "peer")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | native.NOFOLLOW, 0o600)
    try:
        if not native.lock(fd, wait=False):
            yield None
            return
        yield fd
    finally:
        os.close(fd)


def dispatch(target, job, began, deadline):
    me, key = job["pid"], job["key"]

    def commit():
        with state() as s:
            if (
                time.monotonic() >= deadline
                or same_key(s, me, key, remote=True)
                or any(j.get("where") == "remote" for j in s["running"])
                or not any(j["pid"] == me for j in s["waiting"])
            ):
                return False
            s["waiting"] = [j for j in s["waiting"] if j["pid"] != me]
            remote = {**job, "mem": 0, "where": "remote", "since": time.time()}
            remote.pop("output", None)
            s["running"].append(remote)
        say(
            f"starting check {target.name} on {target.host}"
            if isinstance(target, checks.Check)
            else "starting on the remote Mac in a private source copy"
        )
        log(event="remote", over=False, waited=round(time.time() - began, 1), mem=0)
        return True

    with peer_slot() as fd:
        if fd is None:
            return "reserved"
        last = os.read(fd, 80).decode().split()
        if len(last) == 2 and 0 <= time.time() - float(last[0]) < 25:
            return last[1]
        try:
            attempt = (
                checks.attempt
                if isinstance(target, checks.Check)
                else placement.attempt
            )
            reason = attempt(target, deadline, commit)
        except (ValueError, OSError, EOFError, subprocess.SubprocessError):
            reason = "unavailable"
        if reason in ("busy", "unavailable"):
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, 0)
            os.write(fd, f"{time.time()} {reason}".encode())
        return reason


def wait_turn(mem, key, label, candidate=None, *, once=False, named_command=None):
    me, began = os.getpid(), time.time()
    job = {
        "pid": me,
        "start": started(me),
        "mem": mem,
        "key": key,
        "label": label,
        "since": began,
        "managed": True,
    }
    if named_command:
        _, output, _ = describe_command(named_command)
        if output:
            job["output"] = output
    limit, noted = config()["max_wait"], None
    if not math.isfinite(limit) or limit < 0 or not math.isfinite(mem) or mem <= 0:
        raise ValueError
    if once:
        limit = 0
    if label.startswith("swiftc "):  # often run under a short timeout
        limit = min(limit, 120)
    deadline = time.monotonic() + limit
    refresh = retry_at = 0
    ready = candidate is not None
    target = None
    peer = "local only"
    while True:
        # Keep the fallback VM probe outside the shared lock and bound its frequency.
        if time.monotonic() >= refresh:
            pressure = squeeze()
            refresh = time.monotonic() + 10
        load = backlog()
        pool = budget(pressure, load)
        hot = blocked(pressure, load)
        with state() as s:
            now = time.time()
            if not any(j["pid"] == me for j in s["waiting"]):
                s["waiting"].append(job)
            expired = time.monotonic() >= deadline
            go = (
                (not expired or (limit == 0 and noted is None))
                and not hot
                and may_start(s, me, pool, now)
            )
            can_probe = not same_key(s, me, key, remote=True)
            if go or expired:
                s["waiting"] = [j for j in s["waiting"] if j["pid"] != me]
            if go:
                s["running"].append({**job, "since": now})
            running = [j for j in s["running"] if j["pid"] != me]
        if go:
            if noted is not None:
                say(f"starting after {now - began:.0f}s")
            log(
                label=label,
                mem=mem,
                waited=round(now - began, 1),
                over=False,
                pool=pool,
            )
            return
        if ready and can_probe and not expired and time.monotonic() >= retry_at:
            try:
                target = (
                    candidate
                    if isinstance(candidate, checks.Check)
                    else placement.project(*candidate)
                )
            except (ValueError, OSError, subprocess.SubprocessError):
                target = None
            ready = target is not None
            if ready:
                peer = dispatch(target, job, began, deadline)
                retry_at = time.monotonic() + (3 if peer == "reserved" else 25)
                if peer in ("inputs", "toolchain", "changed"):
                    ready = False
                if time.monotonic() >= deadline:
                    continue
        if expired or noted is None or now - noted > NOTE_EVERY:
            first = noted is None
            noted = now
            used = sum(j["mem"] for j in running)
            reservations = Reservations(running)
            key_busy = not reservations.reserve_key(key)
            same = key_busy or not reservations.reserve_key(job.get("output"))
            why = (
                f"the {key[5:]} lane is busy"
                if key_busy and key.startswith("lane:")
                else "another build is using the same target folder"
                if same
                else f"needs {mem:g} GB, {used:g} of {pool:g} GB reserved"
            )
            if hot and not same:
                why = hot
            if not same:
                why += f", remote: {peer}"
            if expired:
                # Raise only after committing the removal from the waiting list.
                log(event="deferred", mem=mem, waited=round(now - began, 1), pool=pool)
                say(
                    f"did not start after {now - began:.0f}s ({why}). Exit 75. Check vapor-grid status before retrying."
                )
                if peer == "unavailable":
                    say(
                        "Check SSH access to the remote host and the caller's sandbox permissions."
                    )
                raise SystemExit(TEMPFAIL)
            say(
                f"waiting for a turn ({why}). Do not launch a second copy. See vapor-grid status."
            )
            if first and peer == "unavailable":
                say(
                    "Remote host unavailable. If the sandbox blocks SSH, use the normal approval path for this command."
                )
            if first:
                say(
                    f"If blocked after {limit:g}s, this command exits 75 without starting."
                )
        time.sleep(min(POLL, max(0, deadline - time.monotonic())))


def launch(cmd, reserved=False):
    try:
        if not native.WINDOWS:
            os.execvp(cmd[0], cmd)
        # Resolve npm.cmd and other PATHEXT launchers. Windows interprets
        # batch files with cmd.exe even when shell=False.
        exe = shutil.which(cmd[0])
        if not exe:
            say(f"cannot find {cmd[0]} on PATH")
            return 127
        cmd = [exe, *cmd[1:]]
        if exe.lower().endswith((".cmd", ".bat")) and any(
            re.search(r'[&|<>^%!\r\n"]', arg) for arg in cmd
        ):
            say("use a native executable for arguments with shell characters")
            return 2
        # Windows exec replaces the wrapper with a different PID. Transfer
        # ownership under the queue lock, then wait for the exact exit code.
        proc = None
        try:
            try:
                with state() if reserved else contextlib.nullcontext() as s:
                    proc = subprocess.Popen(cmd)
                    if reserved:
                        for job in s["running"]:
                            if job["pid"] == os.getpid():
                                job.update(pid=proc.pid, start=started(proc.pid))
            except Exception:
                if proc is None:
                    raise
                # A failed atomic replace leaves the wrapper's reservation in
                # place. Keep the wrapper alive until the child has exited.
                say("cannot transfer the reservation. Waiting for the command.")
            return proc.wait()
        except KeyboardInterrupt:
            if proc is not None:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait()
            return 130
    except OSError as e:
        say(f"cannot run {cmd[0]}: {e.strerror}")
        sys.exit(127 if e.errno == errno.ENOENT else 126)


def queue(cmd, get, candidate=None, *, named=False):
    reserved = False
    held = os.environ.get("VAPOR_GRID_HELD", "")
    if (
        not (held.isdigit() and started(int(held)) is not None)
        and os.environ.get("VAPOR_GRID") != "0"
    ):
        try:
            wait_turn(*get(), candidate, named_command=cmd if named else None)
            reserved = True
            os.environ["VAPOR_GRID_HELD"] = str(os.getpid())
        except Exception as e:
            say(
                f"cannot confirm a reservation ({type(e).__name__}). Exit 75. Check vapor-grid status."
            )
            raise SystemExit(TEMPFAIL)
    return launch(cmd, reserved)


def hosts():
    host, approved = placement.remote_config() if native.MAC else (None, {})
    system = "This Mac" if native.MAC else "Windows" if native.WINDOWS else "Linux"
    print(f"local   {system}")
    entries = checks.configured()
    peers = {item.host for item in entries.values() if item.host}
    incoming = sorted(item.name for item in entries.values() if item.accept)
    for name in incoming:
        print(f"accept  {name} (incoming check)")
    for peer in sorted(peers):
        print(f"remote  {peer} (named checks)")
    if host:
        print(f"remote  {host} ({len(approved)} configured)")
    elif not peers and not incoming:
        print("Remote checks are off.")


def status(jobs_only=False):
    with state() as s:
        pass
    if jobs_only:
        return jobs(s)
    q, load = squeeze(), backlog()
    pool = budget(q, load)
    compression = (
        "compression unknown"
        if q is None
        else f"{q:.0%} of RAM is holding compressed memory"
    )
    cpu = "load unknown" if load is None else f"sustained load per core {load:.2f}"
    if not native.MAC:
        compression = (
            "available memory unknown" if q is None else f"{1 - q:.0%} of RAM available"
        )
    if native.WINDOWS:
        cpu = "CPU use unknown" if load is None else f"CPU use {load:.0%}"
    print(
        f"{sum(j['mem'] for j in s['running']):g} of {pool:g} GB reserved, {compression}, {cpu}."
    )
    reason = blocked(q, load)
    print(
        "Local starts "
        + ("paused for " + reason if reason else "subject to reservations")
        + "."
    )
    hosts()
    jobs(s)


def jobs(s):
    if not s["running"] and not s["waiting"]:
        print("No running or waiting jobs.")
    for k in ("running", "waiting"):
        for j in s[k]:
            print(
                f"  {k:8} {j['mem']:>4g} GB  {(time.time() - j['since']) / 60:5.1f} min  pid {j['pid']:<6} {j.get('where', 'local')} {j['label']}"
            )


HELP = """Queue commands across terminals on macOS, Linux, and Windows.

vapor-grid run --lane web -- npm test
vapor-grid run [--mem GB] [--lane NAME] [--verify-only] -- COMMAND
vapor-grid check [NAME]            List saved checks or run one
vapor-grid status                  Show capacity, hosts, and jobs
vapor-grid hosts                   List configured hosts without connecting
vapor-grid jobs                    List running and waiting jobs
vapor-grid files cargo|swift       Preview a Mac source transfer

Jobs in one lane take turns. Grid reserves 2 GB by default, estimates Cargo
and Swift jobs, and reserves 6 GB for xcodebuild. A queue timeout returns 75.
Named checks use ~/.config/vapor-grid/checks.json. SSH needs approval on
both computers and matching clean commits. Set VAPOR_GRID_LOCAL=1 to stay local.
On a Mac, --verify-only allows disposable Cargo or Swift builds with remote.json.
https://vapor.town/docs/grid"""


def named(args):
    try:
        entries = checks.configured()
    except (ValueError, OSError, RuntimeError, OverflowError):
        say("cannot read checks.json. Check the fields and file permissions.")
        return 2
    if not args:
        if not entries:
            print("No saved checks. See https://vapor.town/docs/grid#checks")
        for name in sorted(entries):
            check = entries[name]
            role = "accept incoming" if check.accept else (check.host or "local")
            print(f"{name}  {check.mem:g} GB  lane {check.lane}  {role}")
        return 0
    if len(args) != 1 or args[0] not in entries:
        say("choose a saved name from vapor-grid check")
        return 2
    check = entries[args[0]]
    if not check.cwd.is_dir():
        say("cannot find the working folder for this check")
        return 2
    os.chdir(check.cwd)
    remote = check.host and os.environ.get("VAPOR_GRID_LOCAL") != "1"
    return queue(check.command, check.reservation, check if remote else None, named=True)


def standard_tool(tool):
    """Only look through this installation's own wrapper."""
    wrapper = Path(__file__).resolve().with_name("shim")
    for folder in os.get_exec_path():
        exe = shutil.which(tool, path=folder or ".")
        if exe and not (wrapper.exists() and os.path.samefile(exe, wrapper)):
            return exe == placement.worker.TOOLS[tool]
    return False


def main(a):
    if a[:1] == ["check"]:
        return named(a[1:])
    if a == ["_peer"]:
        return checks.accept(wait_turn, launch)
    if a[:1] == ["files"] and not native.MAC:
        say(
            "file transfer is available on macOS. For other systems, use vapor-grid check."
        )
        return 2
    if a[:1] == ["files"] and len(a) == 2 and a[1] in placement.worker.TOOLS:
        try:
            return placement.preview(a[1])
        except (OSError, ValueError, subprocess.SubprocessError):
            say(
                "cannot prepare the snapshot. Check the Git checkout and the input rules at https://vapor.town/docs/grid"
            )
            return 1
    if (
        a[:1] == ["_wrap"] and len(a) >= 4 and "--" in a[3:]
    ):  # _wrap TOOL REAL [PREFIX...] -- ARGS
        i = a.index("--")
        tool, args = a[1], a[i + 1 :]
        candidate = (
            (tool, args, False)
            if (
                native.MAC
                and tool in placement.worker.TOOLS
                and a[2] in (placement.worker.TOOLS[tool], "/usr/bin/xcrun")
            )
            else None
        )
        return queue(a[2:i] + args, lambda: describe(tool, args), candidate)
    if a[:1] == ["run"]:
        a, mem, lane, verify = a[1:], None, None, False
        while len(a) > 1 and a[0] in ("--mem", "--lane", "--verify-only"):
            if a[0] == "--verify-only":
                verify, a = True, a[1:]
                continue
            if a[0] == "--mem":
                try:
                    mem = float(a[1])
                except ValueError:
                    say("use --mem with a positive number of GB")
                    return 2
            else:
                lane = a[1]
                if not re.fullmatch("[A-Za-z0-9_.-]{1,80}", lane):
                    say(
                        "use a lane name with letters, numbers, dots, underscores, or hyphens"
                    )
                    return 2
            a = a[2:]
        a = a[1:] if a[:1] == ["--"] else []
        if a and a[0] and (mem is None or (math.isfinite(mem) and mem > 0)):
            candidate = (
                (a[0], a[1:], verify)
                if native.MAC and a[0] in placement.worker.TOOLS and standard_tool(a[0])
                else None
            )

            def reservation():
                estimate, key, label = describe_command(a, lane=lane)
                return mem or estimate, "lane:" + lane if lane else key, label

            return queue(a, reservation, candidate)
        say("use vapor-grid run [--mem GB] [--lane NAME] -- COMMAND")
        return 2
    elif a == ["status"]:
        return status()
    elif a == ["hosts"]:
        return hosts()
    elif a == ["jobs"]:
        return status(jobs_only=True)
    print(HELP)
    return 0 if a[:1] in ([], ["--help"], ["-h"], ["help"]) else 2


def entrypoint():
    try:
        if sys.platform not in ("darwin", "linux", "win32"):
            say("Vapor Grid supports macOS, Linux, and Windows")
            sys.exit(1)
        sys.exit(main(sys.argv[1:]))
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        EOFError,
        RuntimeError,
        subprocess.SubprocessError,
    ):
        say(
            "cannot read configuration or queue. Check ~/.config/vapor-grid and the state directory."
        )
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    entrypoint()

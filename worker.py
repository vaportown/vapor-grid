"""One SSH session holds the remote reservation through cleanup. No daemon."""

import io
import json
import math
import os
import platform
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

TOOLS = {"cargo": "/opt/homebrew/bin/cargo", "swift": "/usr/bin/swift"}
MAX_BYTES = 64 * 1024**2
PATH = "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"


def output(*argv):
    return subprocess.check_output(
        argv,
        env={"PATH": PATH, "LC_ALL": "C"},
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        timeout=6,
        text=True,
    ).strip()


def versions(tool):
    binaries = [TOOLS[tool]]
    if tool == "cargo":
        binaries.append("/opt/homebrew/bin/rustc")
    return [platform.machine()] + [
        output(exe, "--version").splitlines()[0] for exe in binaries
    ]


def cargo_configured(start, home):
    # A private HOME changes Cargo's global config, but Cargo also searches
    # every physical parent of the working directory, including the login home.
    if not home.is_absolute():
        return True
    try:
        start = start.resolve(strict=True)
        for parent in dict.fromkeys((start, *start.parents, home)):
            folder = parent / ".cargo"
            try:
                mode = folder.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(mode):
                return True
            for name in ("config", "config.toml"):
                try:
                    (folder / name).lstat()
                except FileNotFoundError:
                    continue
                return True
    except (OSError, RuntimeError):
        return True
    return False


def capacity(folder):
    """Each decision uses fresh CPU intervals, independent of the login shell."""
    cores, ram, used, pressure = map(
        int,
        output(
            "/usr/sbin/sysctl",
            "-n",
            "hw.ncpu",
            "hw.memsize",
            "vm.compressor_bytes_used",
            "kern.memorystatus_vm_pressure_level",
        ).split(),
    )
    if cores < 1 or ram < 1 or not 0 <= used < ram / 4 or pressure != 1:
        return False
    if not output("/usr/bin/pmset", "-g", "batt").startswith(
        "Now drawing from 'AC Power'"
    ):
        return False
    # Leave 10 GiB free after a 24 GiB build allowance.
    if shutil.disk_usage(folder).free < 34 * 1024**3:
        return False
    lines = output("/usr/sbin/iostat", "-n", "0", "-w", "1", "-c", "3").splitlines()
    if len(lines) != 5:
        return False
    for line in lines[-2:]:
        row = list(map(float, line.split()))
        if (
            len(row) != 6
            or not all(math.isfinite(x) and x >= 0 for x in row)
            or not 98 <= sum(row[:3]) <= 102
            or not 35 <= row[2] <= 100
            or max(row[3:5]) >= cores
        ):
            return False
    return True


def send(text):
    print(text, flush=True)


def receive(n, timeout):
    data = bytearray()
    end = time.monotonic() + timeout
    while len(data) < n:
        if not select.select([0], [], [], max(0, end - time.monotonic()))[0]:
            raise TimeoutError
        part = os.read(0, min(65536, n - len(data)))
        if not part:
            raise EOFError
        data.extend(part)
    return bytes(data)


def unpack(data, folder):
    """Only regular files in a fresh directory. Reject collisions and traversal."""
    remaining = MAX_BYTES
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        for item in archive.infolist():
            path = Path(item.filename)
            mode = item.external_attr >> 16
            remaining -= item.file_size
            if (
                remaining < 0
                or path.is_absolute()
                or ".." in path.parts
                or not path.parts
                or not stat.S_ISREG(mode)
            ):
                raise ValueError
            dest = folder / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("xb") as f:
                f.write(archive.read(item))
            dest.chmod(0o700 if mode & 0o111 else 0o600)


def interrupted(*_):
    raise KeyboardInterrupt


def working_directory(plan, folder):
    work = folder / "src"
    cwd = (work / plan["cwd"]).resolve()
    if not cwd.is_relative_to(work.resolve()):
        raise ValueError
    return cwd


def execute(plan, folder):
    home = folder / "home"
    temp = folder / "temp"
    home.mkdir()
    temp.mkdir()
    env = dict(
        PATH=PATH,
        HOME=str(home),
        TMPDIR=str(temp),
        LANG="en_US.UTF-8",
        CARGO_BUILD_JOBS="4",
        CARGO_INCREMENTAL="0",
        CARGO_NET_RETRY="1",
    )
    proc = subprocess.Popen(
        [TOOLS[plan["tool"]], *plan["args"]],
        cwd=working_directory(plan, folder),
        stdin=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
    )
    try:
        while proc.poll() is None:
            # The local parent holds this pipe open. EOF means SSH disappeared.
            if select.select([0], [], [], 0.25)[0]:
                return 130
        return proc.returncode if proc.returncode >= 0 else 128 - proc.returncode
    finally:
        if proc.returncode is None:
            # Keep the slot until the whole process group stops. A compiler may
            # ignore TERM even after its parent exits and closes its pipes.
            previous = {
                sig: signal.signal(sig, signal.SIG_IGN)
                for sig in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
            }
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                until = time.monotonic() + 1
                while time.monotonic() < until:
                    proc.poll()
                    os.killpg(proc.pid, 0)
                    time.sleep(0.025)
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            finally:
                proc.wait()
                for sig, action in previous.items():
                    signal.signal(sig, action)


def remote():
    import fcntl

    os.umask(0o077)
    for sig in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(sig, interrupted)
    base = Path.home() / "tmp"
    base.mkdir(mode=0o700, exist_ok=True)
    # A directory lock releases even if the SSH process is killed. No stale lockfile.
    slot = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # Only a contested slot can decline the job. After go the client
            # treats every byte as command output and trusts the exit status.
            send("busy")
            return 0
        if not capacity(base):
            send("busy")
            return 0
        send("ready")
        size = int.from_bytes(receive(4, 12), "big")
        if not 0 < size <= 32768:
            raise ValueError
        plan = json.loads(receive(size, 12))
        cargo = plan["tool"] == "cargo"
        if plan["versions"] != versions(plan["tool"]) or (
            cargo and cargo_configured(base, Path.home())
        ):
            send("toolchain")
            return 0
        send("upload")
        size = int.from_bytes(receive(4, 45), "big")
        if not 0 < size <= MAX_BYTES + 1024**2:
            raise ValueError
        with tempfile.TemporaryDirectory(prefix="vapor-grid-", dir=base) as scratch:
            root = Path(scratch)
            (root / "src").mkdir()
            unpack(receive(size, 60), root / "src")
            if not capacity(root):
                send("busy")
                return 0
            if cargo and cargo_configured(working_directory(plan, root), root / "home"):
                send("toolchain")
                return 0
            send("prepared")
            if receive(3, 10) != b"go\n":
                return 1
            if cargo and cargo_configured(working_directory(plan, root), root / "home"):
                # The sender committed the job. Report a failure without a retry.
                print("vapor-grid: remote Cargo settings changed.", file=sys.stderr)
                return 125
            return execute(plan, root)
    finally:
        os.close(slot)


def main():
    try:
        return remote()
    except (KeyboardInterrupt, EOFError, BrokenPipeError):
        return 130
    except Exception as exc:
        print(
            "vapor-grid: remote worker stopped (" + type(exc).__name__ + ")",
            file=sys.stderr,
        )
        return 125


if __name__ == "__main__":
    sys.exit(main())

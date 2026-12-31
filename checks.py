"""Named checks. Both users choose the command locally. SSH carries no invocation."""

import contextlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

if __package__:
    from . import native, placement
else:
    import native
    import placement

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}")
REV = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


@dataclass(frozen=True)
class Check:
    name: str
    cwd: Path
    command: tuple[str, ...]
    lane: str
    mem: float
    host: str | None
    accept: bool

    def reservation(self):
        return self.mem, "lane:" + self.lane, f"check {self.name} in {self.cwd}"


def configured():
    folder = Path.home() / ".config/vapor-grid"
    path = folder / "checks.json"
    try:
        if native.link(path.lstat()):
            raise ValueError
        for parent in (folder.parent, folder):
            st = parent.lstat()
            if native.link(st) or (
                not native.WINDOWS and (st.st_uid != os.getuid() or st.st_mode & 0o022)
            ):
                raise ValueError
        fd = os.open(path, os.O_RDONLY | native.NOFOLLOW | getattr(os, "O_NONBLOCK", 0))
    except FileNotFoundError:
        return {}
    with os.fdopen(fd, encoding="utf-8") as f:
        st = os.fstat(fd)
        if (
            not stat.S_ISREG(st.st_mode)
            or st.st_size > 256 * 1024
            or (not native.WINDOWS and (st.st_uid != os.getuid() or st.st_mode & 0o022))
        ):
            raise ValueError
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError
    checks = {}
    for name, spec in data.items():
        if (
            not NAME.fullmatch(name)
            or not isinstance(spec, dict)
            or (spec.keys() - {"cwd", "command", "mem", "lane", "host", "accept"})
        ):
            raise ValueError
        command = spec.get("command")
        cwd = spec.get("cwd")
        mem = spec.get("mem", 2)
        lane = spec.get("lane", name)
        host = spec.get("host")
        accept = spec.get("accept", False)
        if (
            not isinstance(command, list)
            or not command
            or not command[0]
            or any(not isinstance(a, str) or "\0" in a for a in command)
            or not isinstance(cwd, str)
            or "\0" in cwd
            or not isinstance(lane, str)
            or not NAME.fullmatch(lane)
            or type(mem) not in (float, int)
            or not 0 < mem < float("inf")
            or type(accept) is not bool
            or (
                host is not None
                and (not isinstance(host, str) or not HOST.fullmatch(host) or accept)
            )
        ):
            raise ValueError
        directory = Path(cwd).expanduser()
        if not directory.is_absolute():
            raise ValueError
        checks[name] = Check(name, directory, tuple(command), lane, mem, host, accept)
    return checks


def revision(check):
    """Require a clean, dedicated Git root. Never consult an inherited index."""
    if any(k.startswith("GIT_") for k in os.environ):
        return None
    git = shutil.which("git")
    if not git:
        return None

    def query(*args):
        return subprocess.check_output(
            [git, "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
            cwd=check.cwd,
            stdin=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=8,
        )

    if query("rev-parse", "--show-prefix") not in (b"\n", b"\r\n"):
        return None
    head = query("rev-parse", "--verify", "HEAD").strip().decode("ascii")
    if not REV.fullmatch(head) or query(
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=normal",
        "--ignore-submodules=none",
    ):
        return None
    return head


def read_line(fd, until):
    """Read a bounded protocol line without buffering the command's output.

    Windows select accepts sockets only. Each reader owns a duplicate pipe and
    exits on EOF if the parent closes the transport after a timeout.
    """
    result = bytearray()
    done = threading.Event()
    pipe = os.dup(fd)

    def read():
        try:
            while len(result) < 192:
                byte = os.read(pipe, 1)
                if not byte:
                    break
                result.extend(byte)
                if byte == b"\n":
                    break
        except OSError:
            pass
        finally:
            os.close(pipe)
            done.set()

    threading.Thread(target=read, daemon=True).start()
    if not done.wait(max(0, until - time.monotonic())):
        raise TimeoutError
    if not result.endswith(b"\n"):
        raise EOFError
    return result.decode("ascii").rstrip("\r\n")


def accept(reserve, launch):
    """The peer can select a name only. An accepted check never hops again."""
    request = read_line(0, time.monotonic() + 20).split()
    if len(request) != 3 or request[0] != "grid1" or not REV.fullmatch(request[2]):
        return 2
    _, name, expected = request
    check = configured().get(name)
    if not check or not check.accept or revision(check) != expected:
        print("inputs", flush=True)
        return 1
    os.chdir(check.cwd)
    try:
        reserve(*check.reservation(), once=True, named_command=check.command)
    except SystemExit:
        print("busy", flush=True)
        return 75
    print("prepared", flush=True)
    if read_line(0, time.monotonic() + 15) != "go":
        return 1
    if (
        configured().get(name) != check
        or revision(check) != expected
        or not check.cwd.samefile(".")
    ):
        print(
            "vapor-grid: remote checkout or check changed before launch",
            file=sys.stderr,
        )
        return 1
    os.environ["VAPOR_GRID_HELD"] = str(os.getpid())
    with open(os.devnull, "rb") as empty:
        os.dup2(empty.fileno(), 0)
    return launch(check.command, reserved=True)


def connection(host):
    ssh = shutil.which("ssh") if native.WINDOWS else "/usr/bin/ssh"
    if not ssh:
        raise FileNotFoundError
    return [ssh, *placement.SSH[1:], host, "vapor-grid _peer"]


def attempt(check, deadline, commit):
    head = revision(check)
    if not head or configured().get(check.name) != check:
        return "inputs"
    if time.monotonic() >= deadline:
        return "expired"
    proc = subprocess.Popen(
        connection(check.host), stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0
    )
    committed = False
    try:
        request = f"grid1 {check.name} {head}\n".encode("ascii")
        if proc.stdin.write(request) != len(request):
            raise BrokenPipeError
        reply = read_line(proc.stdout.fileno(), min(deadline, time.monotonic() + 20))
        if reply != "prepared":
            return reply if reply in ("busy", "inputs") else "unavailable"
        if revision(check) != head or configured().get(check.name) != check:
            return "changed"
        if time.monotonic() >= deadline or not commit():
            return "expired"
        # Even a broken write can mean the peer started. Never return to the
        # local scheduler once its reservation has changed to remote.
        committed = True
        if proc.stdin.write(b"go\n") != 3:
            raise BrokenPipeError
        proc.stdin.close()
        shutil.copyfileobj(proc.stdout, sys.stdout.buffer)
        sys.stdout.buffer.flush()
        code = proc.wait()
        if code == 255:
            print(
                "vapor-grid: SSH ended with status 255. Check the job before retrying.",
                file=sys.stderr,
            )
        raise SystemExit(code if code >= 0 else 128 - code)
    except Exception:
        if committed:
            print(
                "vapor-grid: remote outcome unknown. Check the job before retrying.",
                file=sys.stderr,
            )
            raise SystemExit(255)
        raise
    finally:
        # Closing a failed transport must never turn a committed result
        # into a retry on the local queue.
        for stream in (proc.stdin, proc.stdout):
            with contextlib.suppress(OSError):
                stream.close()
        with contextlib.suppress(OSError):
            if proc.poll() is None:
                proc.kill()
            proc.wait()

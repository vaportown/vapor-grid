"""Automatic dispatch for headless checks in approved Git worktrees."""

import io
import json
import os
import re
import select
import shlex
import stat
import subprocess
import sys
import time
import zipfile
from pathlib import Path

if __package__:
    from . import worker
else:
    import worker

HERE = Path(__file__).resolve().parent
SSH = [
    "/usr/bin/ssh",
    "-T",
    "-oBatchMode=yes",
    "-oConnectTimeout=5",
    "-oStrictHostKeyChecking=yes",
    "-oUpdateHostKeys=no",
    "-oClearAllForwardings=yes",
    "-oForwardAgent=no",
    "-oForwardX11=no",
    "-oServerAliveInterval=15",
    "-oServerAliveCountMax=3",
    "-oSendEnv=-*",
    "-oPermitLocalCommand=no",
    "-oControlPath=none",
]

# Output-producing commands need the local target. A separate explicit verification
# mode lets a caller discard the products of a compile-only build.
FLAGS = set(
    """--locked --frozen --offline --all --workspace --all-targets --all-features
--no-default-features --bins --lib --examples --tests --benches --doc --release -r
--quiet -q --verbose -v -vv --keep-going --no-fail-fast --no-capture --nocapture
--exact --show-output --parallel""".split()
)
VALUES = set(
    """-p --package -F --features --exclude --bin --example --bench --test
--filter --skip --configuration -c --jobs -j --num-workers --test-threads
--color --message-format --profile -D -W -A -F""".split()
)
VALUE = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9._,:+*/ -]{0,180}")


def eligible(tool, args, verify=False):
    if not args or os.environ.get("VAPOR_GRID_LOCAL") == "1":
        return False
    if tool not in worker.TOOLS:
        return False
    if args[0] not in (
        {"check", "clippy", "test", "c", "t"} if tool == "cargo" else {"test"}
    ):
        if not (verify and args[0] in ("build", "b")):
            return False
    # Do not silently discard tool overrides or copy the caller's environment.
    if any(
        k in os.environ
        for k in (
            "RUSTFLAGS",
            "CARGO_ENCODED_RUSTFLAGS",
            "RUSTC",
            "RUSTC_WRAPPER",
            "RUSTC_WORKSPACE_WRAPPER",
            "RUSTDOCFLAGS",
            "RUSTUP_TOOLCHAIN",
            "CARGO_HOME",
            "CARGO_TARGET_DIR",
            "CARGO_BUILD_TARGET",
            "CARGO_BUILD_RUSTFLAGS",
            "SDKROOT",
            "DEVELOPER_DIR",
            "MACOSX_DEPLOYMENT_TARGET",
            "SWIFT_EXEC",
            "LLVM_PROFILE_FILE",
            "INSTA_UPDATE",
            "UPDATE_EXPECT",
            "PROPTEST_CASES",
        )
    ):
        return False
    if len(args) > 100:
        return False
    take = None
    after = False
    for arg in args[1:]:
        if take is None and arg == "--" and not after and tool == "cargo":
            after = True
            continue
        if take is None and arg in VALUES:
            take = arg
            continue
        if take is None and "=" in arg:
            take, arg = arg.split("=", 1)
            if take not in VALUES:
                return False
        if take is None and arg.startswith("-"):
            if arg in FLAGS or re.fullmatch(r"-[DAWF][a-zA-Z_][a-zA-Z0-9_:-]*", arg):
                continue
            if re.fullmatch(r"-j[1-4]", arg):
                continue
            return False
        if (
            not VALUE.fullmatch(arg)
            or ".." in arg
            or ("/" in arg and take not in ("-F", "--features"))
        ):
            return False
        if take in ("-j", "--jobs", "--num-workers") and arg not in (
            "1",
            "2",
            "3",
            "4",
        ):
            return False
        if take == "--message-format" and arg not in ("short", "human"):
            return False
        take = None
    return take is None


def git(*args):
    return subprocess.check_output(
        ["/usr/bin/git", "--no-optional-locks", *args],
        timeout=8,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def remote_config():
    """Trust belongs to the user. A checkout cannot choose its own destination."""
    path = Path.home() / ".config/vapor-grid/remote.json"
    try:
        with os.fdopen(
            os.open(path, os.O_RDONLY | os.O_NOFOLLOW_ANY | os.O_NONBLOCK)
        ) as f:
            st = os.fstat(f.fileno())
            if (
                not stat.S_ISREG(st.st_mode)
                or st.st_uid != os.getuid()
                or st.st_mode & 0o022
            ):
                raise ValueError("remote.json must be a file only you can write")
            spec = json.load(f)
    except FileNotFoundError:
        return None, {}
    if not isinstance(spec, dict) or set(spec) != {"host", "projects"}:
        raise ValueError("expected host and projects")
    host, projects = spec["host"], spec["projects"]
    if not isinstance(host, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}", host
    ):
        raise ValueError("expected an SSH host name or alias")
    if not isinstance(projects, dict) or not projects:
        raise ValueError("expected at least one project")
    approved = {}
    for folder, tools in projects.items():
        path = Path(folder).expanduser()
        if (
            not path.is_absolute()
            or not isinstance(tools, list)
            or not tools
            or any(not isinstance(t, str) or t not in worker.TOOLS for t in tools)
        ):
            raise ValueError("use an absolute checkout path with cargo or swift")
        approved[path] = tools
    return host, approved


def project(tool, args, verify=False):
    args = list(args)
    start = Path.cwd()
    if tool == "swift" and "--package-path" in args:
        index = args.index("--package-path")
        if index + 1 >= len(args) or "--" in args[:index]:
            return None
        start = Path(args[index + 1]).resolve()
        del args[index : index + 2]
    if not eligible(tool, args, verify) or any(
        k.startswith("GIT_") for k in os.environ
    ):
        return None
    host, approved = remote_config()
    if not host:
        return None
    root = Path(
        git("-C", str(start), "rev-parse", "--show-toplevel")
        .decode()
        .removesuffix("\n")
    ).resolve()
    if tool in approved.get(root, ()) and start.is_relative_to(root):
        if tool == "cargo" and not (root / "Cargo.lock").is_file():
            return None
        if tool == "swift" and not (root / "Package.swift").is_file():
            return None
        command = list(args)
        before = args[: args.index("--")] if "--" in args else args
        if tool == "cargo" and not {"--locked", "--frozen"}.intersection(before):
            command.insert(1, "--locked")
        if tool == "swift" and not any(
            a in ("-j", "--jobs") or a.startswith(("-j", "--jobs=")) for a in args
        ):
            command[1:1] = ["--jobs", "4"]
        return (
            host,
            root,
            dict(cwd=str(start.relative_to(root)), tool=tool, args=command),
        )
    return None


def source_path(path, tool):
    parts = path.lower().split("/")
    if not path or path.startswith("/") or ".." in parts or any(not s for s in parts):
        raise ValueError
    if parts[0] in (".github", ".gitignore", ".gitattributes"):
        return False
    if (
        any(
            s
            in (
                ".ssh",
                ".aws",
                ".git",
                ".gnupg",
                ".config",
                ".cargo",
                ".netrc",
                ".npmrc",
                ".pypirc",
                "auth.json",
                "credentials",
                "credentials.json",
                "id_rsa",
                "id_ed25519",
                ".env",
            )
            or s.startswith(".env.")
            for s in parts
        )
        or parts[-1].endswith(
            (
                ".key",
                ".pem",
                ".p12",
                ".p8",
                ".pfx",
                ".mobileprovision",
                ".db",
                ".sqlite",
                ".sqlite3",
                ".keychain",
                ".keychain-db",
                ".jks",
                ".env",
                ".pfx",
                ".kdbx",
                ".ovpn",
                ".gpg",
                ".keystore",
                ".ppk",
                ".secrets",
                ".log",
            )
        )
        or parts[-1].endswith(".der")
        or any(s.startswith(".") for s in parts)
    ):
        raise ValueError
    if tool == "swift":
        return parts[0] in (
            "sources",
            "tests",
            "resources",
            "package.swift",
            "package.resolved",
        )
    if len(parts) == 1:
        return parts[0] in (
            "cargo.toml",
            "cargo.lock",
            "rust-toolchain.toml",
            "build.rs",
            "readme.md",
            "license",
        )
    return parts[0] in ("crates", "src", "tests", "benches", "examples", "fixtures")


def snapshot(folder, tool):
    """Only indexed paths, with the working copy's bytes. Never traverse symlinks."""
    if (folder / ".cargo").exists() or (folder / ".env").exists():
        raise ValueError
    names = git(
        "-C", str(folder), "ls-files", "-z", "--others", "--exclude-standard", "--", "."
    )
    # Even a new root-level Rust module could be included by a tracked file.
    if names:
        raise ValueError
    data = io.BytesIO()
    remaining = worker.MAX_BYTES
    records = git("-C", str(folder), "ls-files", "-z", "--stage", "--", ".")
    with zipfile.ZipFile(data, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for record in records.split(b"\0"):
            if not record:
                continue
            info, name = record.split(b"\t", 1)
            name = name.decode()
            if not source_path(name, tool):
                continue
            mode, _, stage = info.split()
            if stage != b"0" or mode not in (b"100644", b"100755"):
                raise ValueError
            path = folder / name
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW_ANY)
            except FileNotFoundError:
                continue  # tracked deletion in the working tree
            with os.fdopen(fd, "rb") as source:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or st.st_size > min(
                    remaining, 8 * 1024**2
                ):
                    raise ValueError
                content = source.read(st.st_size + 1)
                if (
                    len(content) != st.st_size
                    or os.fstat(fd).st_mtime_ns != st.st_mtime_ns
                ):
                    raise ValueError
                remaining -= len(content)
                entry = zipfile.ZipInfo(name)
                entry.external_attr = st.st_mode << 16
                archive.writestr(
                    entry, content, compress_type=zipfile.ZIP_DEFLATED, compresslevel=1
                )
    required = {"Cargo.toml", "Cargo.lock"} if tool == "cargo" else {"Package.swift"}
    if (
        not required.issubset(archive.namelist())
        or data.tell() > worker.MAX_BYTES + 1024**2
    ):
        raise ValueError
    return data.getvalue()


def preview(tool):
    """List the paths a transfer would include without opening an SSH connection."""
    root = Path(
        git("rev-parse", "--show-toplevel").decode().removesuffix("\n")
    ).resolve()
    with zipfile.ZipFile(io.BytesIO(snapshot(root, tool))) as archive:
        for name in archive.namelist():
            print(json.dumps(name, ensure_ascii=True))


def command(host):
    # Only fixed, installed code goes through the remote shell. All user data travels
    # over stdin, after a successful capacity check. No login or environment forwarding.
    return SSH + [
        host,
        "/opt/homebrew/bin/python3 -ISBu -c "
        + shlex.quote((HERE / "worker.py").read_text()),
    ]


def read_reply(proc, until):
    reply = bytearray()
    while len(reply) < 32:
        if not select.select([proc.stdout], [], [], max(0, until - time.monotonic()))[
            0
        ]:
            raise TimeoutError
        byte = os.read(proc.stdout.fileno(), 1)
        if not byte:
            raise EOFError
        if byte == b"\n":
            return reply.decode("ascii")
        reply.extend(byte)
    raise ValueError


def upload(proc, data, deadline):
    buf = memoryview(len(data).to_bytes(4, "big") + data)
    while buf:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([], [proc.stdin], [], remaining)[1]:
            raise TimeoutError
        buf = buf[os.write(proc.stdin.fileno(), buf[:4096]) :]


def attempt(target, deadline, commit):
    """Return a pre-launch reason, or exit with the command status after commit."""
    host, folder, plan = target

    def authorized():
        current, approved = remote_config()
        return current == host and plan["tool"] in approved.get(folder, ())

    if not authorized():
        return "inputs"
    proc = subprocess.Popen(
        command(host), stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0
    )
    committed = False
    try:
        until = lambda n: min(deadline, time.monotonic() + n)
        reply = read_reply(proc, until(16))
        if reply != "ready":
            return "busy" if reply == "busy" else "unavailable"
        if time.monotonic() >= deadline:
            return "expired"
        meta = dict(plan, versions=worker.versions(plan["tool"]))
        upload(proc, json.dumps(meta).encode(), until(5))
        reply = read_reply(proc, until(15))
        if reply != "upload":
            return "toolchain" if reply == "toolchain" else "unavailable"
        try:
            data = snapshot(folder, plan["tool"])
        except (OSError, ValueError, subprocess.SubprocessError):
            return "inputs"
        if not authorized() or time.monotonic() >= deadline:
            return "inputs"
        upload(proc, data, until(60))
        if read_reply(proc, until(20)) != "prepared":
            return "busy"
        # Edits during a transfer must not produce a passing result for an older tree.
        if time.monotonic() >= deadline:
            return "expired"
        if not authorized():
            return "inputs"
        if snapshot(folder, plan["tool"]) != data:
            return "changed"
        if time.monotonic() >= deadline or not authorized() or not commit():
            return "expired"
        committed = True
        if proc.stdin.write(b"go\n") != 3:
            raise BrokenPipeError
        while True:
            chunk = proc.stdout.read(65536)
            if not chunk:
                break
            sys.stdout.buffer.write(chunk)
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
        proc.stdin.close()
        proc.stdout.close()
        if proc.poll() is None:
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

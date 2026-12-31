"""Automatic dispatch for headless checks in approved Git worktrees."""

import hashlib
import io
import json
import os
import posixpath
import re
import select
import shlex
import shutil
import stat
import subprocess
import sys
import time
import tomllib
import unicodedata
import zipfile
from fnmatch import fnmatchcase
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


def local_settings(tool):
    # Do not silently discard tool overrides or copy the caller's environment.
    if os.environ.get("VAPOR_GRID_LOCAL") == "1" or any(
        k.startswith("GIT_") for k in os.environ
    ):
        return True
    if tool == "cargo":
        if os.environ.get("CARGO_BUILD_JOBS") not in (None, "1", "2", "3", "4"):
            return True
        if os.environ.get("CARGO_TERM_COLOR") not in (None, "auto", "always", "never"):
            return True
        for key in os.environ:
            if key in ("CARGO_BUILD_JOBS", "CARGO_TERM_COLOR"):
                continue
            if key.startswith(
                (
                    "CARGO_", "RUST_", "RUSTC_", "RUSTDOC_", "RUSTUP_", "CLIPPY_",
                    "CC_", "CXX_", "AR_", "CFLAGS_", "CXXFLAGS_", "PKG_CONFIG_",
                )
            ) or key in (
                "CARGO", "RUSTDOC", "CC", "CXX", "AR", "LD", "CFLAGS", "CXXFLAGS",
                "CPPFLAGS", "LDFLAGS", "PKG_CONFIG", "LIBCLANG_PATH",
                "BINDGEN_EXTRA_CLANG_ARGS",
            ):
                return True
    return any(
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
    )


def eligible(tool, args, verify=False):
    if not args or tool not in worker.TOOLS or local_settings(tool):
        return False
    if args[0] not in (
        {"check", "clippy", "test", "c", "t"} if tool == "cargo" else {"test"}
    ):
        if not (verify and args[0] in ("build", "b")):
            return False
    if len(args) > 100:
        return False
    take = None
    after = False
    for index, arg in enumerate(args[1:], 1):
        if take is None and arg == "--" and not after and tool == "cargo":
            # Allow only this complete libtest suffix after validated Cargo options.
            if args[0] == "test" and tuple(args[index + 1:]) == ("--format", "pretty"):
                return True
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
        ["/usr/bin/git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
        timeout=8,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field in remote.json")
    return obj


def check_collisions(names):
    """Two Git names can refer to the same file on a Mac."""
    files, directories = set(), set()
    for name in names:
        key = unicodedata.normalize("NFD", name).casefold()
        if key in files or key in directories:
            raise ValueError
        files.add(key)
        while "/" in key:
            key = key.rsplit("/", 1)[0]
            if key in files:
                raise ValueError
            directories.add(key)


def check_pins(pins):
    if not isinstance(pins, dict):
        raise ValueError
    for name, digest in pins.items():
        if (
            not isinstance(name, str)
            or not isinstance(digest, str)
            or not re.fullmatch("[0-9a-f]{64}", digest)
        ):
            raise ValueError
        if name == ".vapor/checks.json":
            continue
        source_path(name, "cargo")  # A digest cannot override a credential exclusion.
        if (
            len(name) > 1024
            or any(
                not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}", part)
                for part in name.split("/")
            )
            or not name.endswith(
                (".txt", ".md", ".json", ".jsonl", ".csv", ".toml", ".sql", ".sha256")
            )
            or re.search(
                r"auth|credential|password|passwd|secret|token|private|key|id_(?:rsa|dsa|ed|ec)"
                r"|(?:^|[./_-])(?:pem|p12|p8|pfx|der|env|netrc|keystore|gpg|ppk)[./_-]",
                name.lower(),
            )
        ):
            raise ValueError
    check_collisions(pins)


def settings():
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
            try:
                spec = json.load(f, object_pairs_hook=unique_keys)
            except RecursionError:
                raise ValueError from None
    except FileNotFoundError:
        return None, {}, {}
    if not isinstance(spec, dict) or set(spec) != {"host", "projects"}:
        raise ValueError("expected host and projects")
    host, projects = spec["host"], spec["projects"]
    if not isinstance(host, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}", host
    ):
        raise ValueError("expected an SSH host name or alias")
    if not isinstance(projects, dict) or not projects:
        raise ValueError("expected at least one project")
    approved, inputs = {}, {}
    for folder, tools in projects.items():
        path = Path(folder).expanduser()
        if isinstance(tools, dict):
            if set(tools) != {"tools", "cargo_inputs_sha256"}:
                raise ValueError
            pins, tools = tools["cargo_inputs_sha256"], tools["tools"]
            check_pins(pins)
            inputs[path] = pins
        if (
            not path.is_absolute()
            or path in approved
            or not isinstance(tools, list)
            or not tools
            or any(not isinstance(t, str) or t not in worker.TOOLS for t in tools)
            or (path in inputs and "cargo" not in tools)
        ):
            raise ValueError("use an absolute checkout path with cargo or swift")
        approved[path] = tools
    return host, approved, inputs


def remote_config():
    host, approved, _ = settings()
    return host, approved


def cargo_settings(start, args):
    home = Path(os.environ.get("HOME", ""))
    if worker.cargo_configured(start, home):
        return True
    tools = ["rustc", "rustdoc"]
    if args[0] == "clippy":
        # Cargo prepends its own bin directory when PATH omits it.
        bins = str(home / ".cargo/bin")
        if bins not in os.get_exec_path() and shutil.which("cargo-clippy", path=bins):
            return True
        tools.extend(("cargo-clippy", "clippy-driver"))
    for tool in tools:
        standard = shutil.which(tool, path=worker.PATH)
        if not standard or shutil.which(tool) != standard:
            return True
    return False


def project(tool, args, verify=False):
    args = list(args)
    start = Path.cwd()
    if tool == "swift" and "--package-path" in args:
        index = args.index("--package-path")
        if index + 1 >= len(args) or "--" in args[:index]:
            return None
        start = Path(args[index + 1]).resolve()
        del args[index : index + 2]
    if not eligible(tool, args, verify):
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
        if tool == "cargo" and (
            not (root / "Cargo.lock").is_file() or cargo_settings(start, args)
        ):
            return None
        if tool == "swift" and not (root / "Package.swift").is_file():
            return None
        command = list(args)
        before = args[: args.index("--")] if "--" in args else args
        if tool == "cargo":
            defaults = [] if {"--locked", "--frozen"}.intersection(before) else ["--locked"]
            if "CARGO_BUILD_JOBS" in os.environ and not any(
                a == "--jobs" or a.startswith(("-j", "--jobs=")) for a in before
            ):
                defaults.append("--jobs=" + os.environ["CARGO_BUILD_JOBS"])
            if "CARGO_TERM_COLOR" in os.environ and not any(
                a == "--color" or a.startswith("--color=") for a in before
            ):
                defaults.append("--color=" + os.environ["CARGO_TERM_COLOR"])
            command[1:1] = defaults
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


def cargo_manifest_paths(content):
    """Return local file references Cargo declares, including target-specific crates."""
    manifest = tomllib.loads(content.decode())
    package = manifest.get("package", {})
    if isinstance(package.get("build"), str):
        yield package["build"]
    if "workspace" in package:
        yield posixpath.join(package["workspace"], "Cargo.toml")
    for kind in ("lib", "bin", "test", "example", "bench"):
        targets = [manifest.get("lib", {})] if kind == "lib" else manifest.get(kind, [])
        for target in targets:
            if "path" in target:
                yield target["path"]
    workspace = manifest.get("workspace", {})
    for member in workspace.get("members", []):
        yield posixpath.join(member, "Cargo.toml")
    groups = [manifest.get("replace", {}), *manifest.get("patch", {}).values()]
    for table in (manifest, workspace, *manifest.get("target", {}).values()):
        groups.extend(
            values
            for key, values in table.items()
            if key.replace("_", "-")
            in ("dependencies", "build-dependencies", "dev-dependencies")
        )
    for group in groups:
        for dep in group.values():
            if isinstance(dep, dict) and "path" in dep:
                yield posixpath.join(dep["path"], "Cargo.toml")


# A direct literal can prove an input is missing. Never use a source reference
# as permission to add a file. Leave computed paths to a prepared checkout.
INCLUDE = re.compile(r"\binclude(?:_str|_bytes)?\s*(?=!|/\*|//)")
LITERAL = re.compile(
    r'!\s*[\[({]\s*(?:r(#{0,255}))?"([^"\\\r\n]+)"(?(1)\1)\s*,?\s*[])}]'
)


def rust_paths(content):
    source = content.decode()
    for macro in INCLUDE.finditer(source):
        literal = LITERAL.match(source, macro.end())
        if not literal:
            raise ValueError
        yield literal[2]


def cargo_inputs(name, content, indexed):
    manifest = posixpath.basename(name) == "Cargo.toml"
    if not manifest and not name.endswith(".rs"):
        return
    try:
        for path in cargo_manifest_paths(content) if manifest else rust_paths(content):
            if not path or path.startswith("/") or "\\" in path or ":" in path:
                raise ValueError
            target = posixpath.normpath(posixpath.join(posixpath.dirname(name), path))
            if target == ".." or target.startswith("../"):
                raise ValueError
            if manifest and target.endswith("/Cargo.toml") and "*" in target:
                members = {item for item in indexed if fnmatchcase(item, target)}
                if not members:
                    raise ValueError
                yield from members
            else:
                yield target
    except (TypeError, AttributeError, RecursionError) as exc:
        raise ValueError from exc


def snapshot(folder, tool):
    pins = settings()[2].get(folder, {}) if tool == "cargo" else {}
    return make_archive(folder, tool, pins)


def make_archive(folder, tool, pins):
    """Only indexed paths, with the working copy's bytes. Never traverse symlinks."""
    if pins:
        if tool != "cargo":
            raise ValueError
        check_pins(pins)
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
    required = {"Cargo.toml", "Cargo.lock"} if tool == "cargo" else {"Package.swift"}
    required.update(pins)
    records = git("-C", str(folder), "ls-files", "-z", "--stage", "--", ".")
    entries = [record.split(b"\t", 1) for record in records.split(b"\0") if record]
    indexed = [name.decode() for _, name in entries]
    check_collisions(indexed)
    with zipfile.ZipFile(data, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for (info, _), name in zip(entries, indexed):
            if name not in pins and not source_path(name, tool):
                continue
            mode, oid, stage = info.split()
            if stage != b"0" or mode not in (b"100644", b"100755"):
                raise ValueError
            path = folder / name
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW_ANY)
            except FileNotFoundError:
                if tool == "cargo":
                    raise ValueError from None
                continue  # tracked deletion in the working tree
            with os.fdopen(fd, "rb") as source:
                st = os.fstat(fd)
                if (
                    not stat.S_ISREG(st.st_mode)
                    or st.st_mode & 0o7000
                    or st.st_size > min(remaining, 8 * 1024**2)
                ):
                    raise ValueError
                content = source.read(st.st_size + 1)
                if (
                    len(content) != st.st_size
                    or os.fstat(fd).st_mtime_ns != st.st_mtime_ns
                ):
                    raise ValueError
                if name in pins:
                    # Compare the bytes in hand to both Git and the local review.
                    blob = hashlib.sha1() if len(oid) == 40 else hashlib.sha256()
                    blob.update(f"blob {len(content)}\0".encode())
                    blob.update(content)
                    if (
                        mode != b"100644"
                        or st.st_mode & 0o111
                        or st.st_nlink != 1
                        or blob.hexdigest().encode() != oid
                        or hashlib.sha256(content).hexdigest() != pins[name]
                    ):
                        raise ValueError
                if tool == "cargo":
                    required.update(cargo_inputs(name, content, indexed))
                remaining -= len(content)
                entry = zipfile.ZipInfo(name)
                entry.external_attr = st.st_mode << 16
                archive.writestr(
                    entry, content, compress_type=zipfile.ZIP_DEFLATED, compresslevel=1
                )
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

    def approval():
        if local_settings(plan["tool"]) or (
            plan["tool"] == "cargo"
            and cargo_settings(folder / plan["cwd"], plan["args"])
        ):
            return None
        current, approved, inputs = settings()
        if current != host or plan["tool"] not in approved.get(folder, ()):
            return None
        return inputs.get(folder, {}) if plan["tool"] == "cargo" else {}

    pins = approval()
    if pins is None:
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
        if approval() != pins:
            return "inputs"
        upload(proc, json.dumps(meta).encode(), until(5))
        reply = read_reply(proc, until(15))
        if reply != "upload":
            return "toolchain" if reply == "toolchain" else "unavailable"
        try:
            data = make_archive(folder, plan["tool"], pins)
        except (OSError, ValueError, subprocess.SubprocessError):
            return "inputs"
        if approval() != pins or time.monotonic() >= deadline:
            return "inputs"
        upload(proc, data, until(60))
        reply = read_reply(proc, until(20))
        if reply != "prepared":
            return "toolchain" if reply == "toolchain" else "busy"
        # Edits during a transfer must not produce a passing result for an older tree.
        if time.monotonic() >= deadline:
            return "expired"
        if approval() != pins:
            return "inputs"
        try:
            if make_archive(folder, plan["tool"], pins) != data:
                return "changed"
        except (OSError, ValueError, subprocess.SubprocessError):
            return "changed"
        if time.monotonic() >= deadline or approval() != pins or not commit():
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

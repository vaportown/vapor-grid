"""Exercise setup, approval, and a remote job with disposable SSH keys.

The only server listens on loopback. Its fake curl serves the binary under
test and a manifest, so this test runs before a public release exists.
"""
import asyncio
import hashlib
import os
from pathlib import Path
import sys

import asyncssh

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import test_portable

BINARY = Path(sys.argv[1]).resolve()


async def main(case):
    case.prepare()
    folder = case.root
    case.settings.unlink()
    case.remote.unlink()
    server = asyncssh.generate_private_key("ssh-ed25519")
    client = asyncssh.generate_private_key("ssh-ed25519")
    key = folder / "test-key"
    client.write_private_key(key)
    key.chmod(0o600)
    fixture = folder / "tools"
    fixture.mkdir()
    mock = fixture / "curl"
    mock.write_text("""#!/bin/sh
set -eu
while [ "$#" -gt 2 ]; do url=$1; shift; done
case "$url" in
    */SHA256SUMS) cp "$MANIFEST" "$2" ;;
    */vapor-grid-*) cp "$BINARY" "$2" ;;
    *) exit 2 ;;
esac
""")
    mock.chmod(0o700)
    digest = hashlib.sha256(BINARY.read_bytes()).hexdigest()
    manifest = folder / "SHA256SUMS"
    manifest.write_text("invalid\n")
    remote_env = dict(case.env, HOME=str(case.peer), VAPOR_GRID_STATE=str(case.peer / "queue"),
                      PATH=f"{fixture}:/usr/bin:/bin", MANIFEST=str(manifest), BINARY=str(BINARY))
    installed = case.peer / ".local/bin/vapor-grid"
    marker = case.peer / "runs"
    seen = []
    drop = False

    class Server(asyncssh.SSHServer):
        def public_key_auth_supported(self):
            return True

        def validate_public_key(self, username, supplied):
            return username == "grid" and supplied == client.convert_to_public()

    async def serve(process):
        command = process.command
        assert command == "sh -s" or command.endswith("_peer; fi")
        child = await asyncio.create_subprocess_exec(
            "/bin/sh", "-c", command, cwd=case.peer, env=remote_env, stdin=-1, stdout=-1, stderr=-1,
        )
        try:
            if command == "sh -s":
                data = await process.stdin.read()
            else:
                hello = await process.stdin.readline()
                assert hello.startswith(b"grid1 suite ")
                child.stdin.write(hello)
                await child.stdin.drain()
                reply = await child.stdout.readline()
                process.stdout.write(reply)
                data = await process.stdin.readline() if reply == b"prepared\n" else b""
                seen.append(data)
            out, err = await child.communicate(data)
            if drop:
                process.exit(255)
            else:
                process.stdout.write(out)
                process.stderr.write(err)
                process.exit(child.returncode)
        except (BrokenPipeError, ConnectionError, asyncssh.Error):
            pass
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()

    async with await asyncssh.listen(
        "127.0.0.1", 0, server_factory=Server, process_factory=serve, server_host_keys=[server], encoding=None
    ) as sock:
        port = sock.get_port()
        trust = folder / "trusted"
        trust.write_bytes(f"[127.0.0.1]:{port} ".encode() + server.export_public_key())
        cfg = folder / "ssh.conf"
        cfg.write_text(f"""Host builder
    User grid
    HostName 127.0.0.1
    Port {port}
    IdentityFile "{key}"
    IdentitiesOnly yes
    IdentityAgent none
    UserKnownHostsFile "{trust}"
""")

        async def cli(*args, code=0, **env):
            program = await asyncio.create_subprocess_exec(
                BINARY, *args, cwd=case.root/"web", stdout=-1, stderr=-1,
                env=dict(case.env, VAPOR_GRID_SSH_CONFIG=str(cfg), **env),
            )
            out, err = await asyncio.wait_for(program.communicate(), 30)
            assert program.returncode == code, (args, program.returncode, out, err)
            return out.strip(), err

        await cli("setup", "builder", code=1)
        assert not installed.exists()
        manifest.write_text("".join(f"{digest}  vapor-grid-{a}-{osname}\n"
                                    for a in ("x86_64", "aarch64")
                                    for osname in ("unknown-linux-musl", "apple-darwin")))
        await cli("setup", "builder")
        assert installed.read_bytes() == BINARY.read_bytes()
        out, _ = await cli("setup", "builder")
        assert b"Keeping" in out
        pair = ["connect", "builder", "suite", "--", "/bin/echo", "local"]
        await cli(*pair, code=2)
        assert not case.settings.exists()
        program = await asyncio.create_subprocess_exec(
            installed, "allow", "suite", "--mem", "0.1", "--", "/bin/sh", "-c",
            'echo ran >> "$HOME/runs"; cat example.txt; exit 17',
            env=remote_env, cwd=case.peer/"web",
        )
        assert await program.wait() == 0
        await cli("save", *pair[2:])
        await cli(*pair)
        await cli(*pair)
        await cli(*pair, "changed", code=2)
        assert not marker.exists()
        assert (await cli("check", "suite"))[0] == b"local"
        assert (await cli("check", "--remote", "suite", code=17))[0] == b"hello"
        assert (await cli("check", "suite", VAPOR_GRID_LOAD="3", VAPOR_GRID_MAX_WAIT="15", code=17))[0] == b"hello"
        drop = True
        out, err = await cli("check", "suite", VAPOR_GRID_LOAD="3", VAPOR_GRID_MAX_WAIT="15", code=255)
        assert out == b"" and b"outcome unknown" in err
        assert marker.read_text().splitlines() == ["ran"] * 3
        assert seen.count(b"go\n") == 3
        print("Verified checksum refusal, install, repeat, consent, probe, local, explicit and automatic SSH, and lost output")


case = test_portable.Handoff()
case.setUp()
try:
    asyncio.run(main(case))
finally:
    case.doCleanups()

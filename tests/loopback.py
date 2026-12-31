"""Exercise setup, approval, and a remote job with disposable SSH keys.

The only server listens on loopback. Its fake curl serves the binary under
test and a manifest, so this test runs before a public release exists.
"""
import asyncio
import hashlib
import json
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
                assert hello.startswith((b"grid1 suite ", b"grid2 "))
                child.stdin.write(hello)
                await child.stdin.drain()
                reply = await child.stdout.readline()
                process.stdout.write(reply)
                data = await process.stdin.readline() if reply == b"prepared\n" else b""
                seen.append(data)
            out, err = await child.communicate(data)
            if drop == "silent":
                process.exit(0)
            elif drop:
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
        cfg.write_text(f"""Host builder worker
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
        drop = False
        for name, other in [("first", "second"), ("second", "first")]:
            script = f"""set -eu
echo {name} >> "$HOME/distributed"
touch "$HOME/{name}"
i=0
until test -f "$HOME/{other}"; do
    i=$((i+1))
    if test "$i" -ge 10; then exit 9; fi
    sleep 1
done
echo grid-case ok {name}
"""
            args = [name, "--mem", "0.1", "--", "/bin/sh", "-c", script]
            await cli("save", *args)
            program = await asyncio.create_subprocess_exec(
                installed, "allow", *args, env=remote_env, cwd=case.peer/"web",
            )
            assert await program.wait() == 0
        batches = case.settings.with_name("batches.json")
        a = dict(check="first", on={"builder":100}, cases=["first"])
        b = dict(check="second", on={"worker":100}, cases=["second"])
        batches.write_text(json.dumps({"group":{"jobs":[a, b]}}))
        aa = ("batch", "group")
        await cli(*aa, VAPOR_GRID_MAX_WAIT="15")
        remote_hits = case.peer / "distributed"
        assert sorted(remote_hits.read_text().splitlines()) == ["first", "second"]
        assert seen.count(b"go\n") == 5
        batches.write_text(json.dumps({"group":{"jobs":[a]}}))
        # A receiver can approve a different command under the same name for
        # a legacy check. It must never substitute it for a batch command.
        approved = case.remote.read_bytes()
        bad = json.loads(approved)
        bad["first"]["command"] = ["/bin/sh", "-c", 'touch "$HOME/wrong"']
        case.remote.write_text(json.dumps(bad))
        _, err = await cli(*aa, code=75, VAPOR_GRID_MAX_WAIT="3")
        assert b"declined" in err and not (case.peer/"wrong").exists()
        case.remote.write_bytes(approved)
        # A busy first choice must let another candidate start. No remote go.
        fallback = dict(a, on={"builder":100, "local":500})
        next_job = dict(b, needs=["first"], on=fallback["on"])
        batches.write_text(json.dumps({"group":{"jobs":[fallback, next_job]}}))
        (folder/"second").touch()
        remote_env["VAPOR_GRID_LOAD"] = "3"
        before = len(seen)
        _, err = await cli(*aa, VAPOR_GRID_MAX_WAIT="15")
        assert b"declined" in err and b"on local passed" in err
        assert seen.count(b"go\n") == 5
        # Pressure applies to the computer. Do not contact it again for
        # every ready check while other destinations have spare capacity.
        assert len(seen) == before + 1
        local_runs = ["first", "second"]
        assert (folder/"distributed").read_text().splitlines() == local_runs
        batches.write_text(json.dumps({"group":{"jobs":[fallback]}}))
        remote_env["VAPOR_GRID_LOAD"] = "0"
        drop = True
        _, err = await cli(*aa, code=255, VAPOR_GRID_MAX_WAIT="15")
        assert b"unknown" in err
        assert seen.count(b"go\n") == 6
        assert len(remote_hits.read_text().splitlines()) == 3
        assert (folder/"distributed").read_text().splitlines() == local_runs
        # A success exit from a wrapper that swallowed the response is not evidence.
        drop = "silent"
        fallback["cases"] = []
        batches.write_text(json.dumps({"group":{"jobs":[fallback]}}))
        await cli(*aa, code=255, VAPOR_GRID_MAX_WAIT="15")
        assert seen.count(b"go\n") == 7
        assert len(remote_hits.read_text().splitlines()) == 4
        assert (folder/"distributed").read_text().splitlines() == local_runs
        drop = False
        # A passing command that dirties only the remote checkout cannot
        # release a local dependent, even with complete case output.
        mutate = ["mutate", "--mem", "0.1", "--", "/bin/sh", "-c",
                  'echo changed > example.txt; echo grid-case ok mut']
        await cli("save", *mutate)
        program = await asyncio.create_subprocess_exec(installed, "allow", *mutate,
                    env=remote_env, cwd=case.peer/"web")
        assert await program.wait() == 0
        batches.write_text(json.dumps({"group":{"jobs":[
            dict(check="mutate",on={"builder":1},cases=["mut"]),
            dict(check="first",needs=["mutate"])
        ]}}))
        out, err = await cli(*aa, code=1, VAPOR_GRID_MAX_WAIT="15")
        assert b"grid-case ok mut" in out and b"commit or remove local changes" in err, (out, err)
        assert (case.peer / "web/example.txt").read_text() == "changed\n"
        assert (folder/"distributed").read_text().splitlines() == local_runs
        assert seen.count(b"go\n") == 8
        print("Verified simultaneous SSH aliases, mismatched commands, refusal, and no replay after go")


case = test_portable.Handoff()
case.setUp()
try:
    asyncio.run(main(case))
finally:
    case.doCleanups()

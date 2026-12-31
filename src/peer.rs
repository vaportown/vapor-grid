use crate::{
    config::{self, Check},
    launch,
    queue::{self, Job},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    env,
    io::{self, Read, Write},
    process::{Child, ChildStdout, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

const SECOND: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct Paused;

impl std::fmt::Display for Paused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the computer paused new starts under pressure")
    }
}

impl std::error::Error for Paused {}

pub(crate) struct Transport(pub(crate) Child);
impl Drop for Transport {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn valid_revision(rev: &str) -> bool {
    matches!(rev.len(), 40 | 64)
        && rev
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub(crate) fn bounded<T: Send + 'static>(
    deadline: Instant,
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let (tx, rx) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let _ = tx.send(run());
    });
    rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .context("timed out waiting for a reply")?
}

fn revision(check: &Check) -> Result<String> {
    revision_at(&check.path()?)
}

pub fn revision_at(path: &std::path::Path) -> Result<String> {
    ensure!(
        !env::vars_os().any(|(k, _)| k.as_encoded_bytes().starts_with(b"GIT_")
            && k != "GIT_PAGER"
            && k != "GIT_TERMINAL_PROMPT"),
        "unset Git environment overrides before connecting"
    );
    let deadline = Instant::now() + 8 * SECOND;
    let query = |args: &[&str]| -> Result<String> {
        let mut git = Transport(
            Command::new("git")
                .args([
                    "--no-pager",
                    "--no-optional-locks",
                    "-c",
                    "core.fsmonitor=false",
                ])
                .args(args)
                .current_dir(path)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .context("check that Git is installed")?,
        );
        let stdout = git.0.stdout.take().unwrap();
        let text = bounded(deadline, move || {
            let mut data = vec![];
            stdout.take(256).read_to_end(&mut data)?;
            Ok(data)
        })?;
        ensure!(
            text.len() < 256,
            "commit or remove local changes and untracked files"
        );
        while git.0.try_wait()?.is_none() {
            ensure!(Instant::now() < deadline, "Git timed out");
            thread::sleep(Duration::from_millis(5));
        }
        ensure!(
            git.0.wait()?.success(),
            "Git could not read the checkout at {}",
            path.display()
        );
        String::from_utf8(text).context("unexpected Git output")
    };
    ensure!(
        matches!(
            query(&["rev-parse", "--show-prefix"])?.as_str(),
            "\n" | "\r\n"
        ),
        "use the root of the Git checkout"
    );
    let rev = query(&["rev-parse", "--verify", "HEAD"])?;
    ensure!(valid_revision(rev.trim()), "unexpected Git revision");
    ensure!(
        query(&[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=normal",
            "--ignore-submodules=none"
        ])?
        .is_empty(),
        "commit or remove local changes and untracked files"
    );
    Ok(rev.trim().to_owned())
}

fn line<R: Read + Send + 'static>(mut reader: R, deadline: Instant) -> Result<(R, String)> {
    bounded(deadline, move || {
        let mut bytes = vec![];
        let mut byte = [0];
        for _ in 0..256 {
            reader.read_exact(&mut byte)?;
            if byte[0] == b'\n' {
                if bytes.last() == Some(&b'\r') {
                    bytes.pop();
                }
                return Ok((reader, String::from_utf8(bytes)?));
            }
            ensure!(byte[0].is_ascii(), "invalid Grid reply");
            bytes.push(byte[0]);
        }
        bail!("Grid message too long")
    })
}

fn request(s: &str) -> Result<(&str, &str, Option<&str>)> {
    let fields: Vec<_> = s.split_ascii_whitespace().collect();
    let signature = match fields.as_slice() {
        ["grid1", _, _] => None,
        ["grid2", _, _, sign] if sign.len() == 64 && valid_revision(sign) => Some(*sign),
        _ => bail!("expected a Grid check and Git revision"),
    };
    ensure!(
        config::name(fields[1], 80) && valid_revision(fields[2]),
        "expected a Grid check name and Git revision"
    );
    Ok((fields[1], fields[2], signature))
}

fn reply(value: &str) -> Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{value}")?;
    out.flush()?;
    Ok(())
}

pub fn accept() -> Result<i32> {
    let (input, message) = line(io::stdin(), Instant::now() + 20 * SECOND)?;
    let (id, expected, signature) = request(&message)?;
    let Some(check) = config::checks()?.remove(id).filter(|c| c.accept) else {
        reply("inputs")?;
        eprintln!("vapor-grid: this server has not approved {id}");
        return Ok(1);
    };
    if signature.is_some_and(|s| s != config::digest(&check.command))
        || revision(&check).as_deref().ok() != Some(expected)
    {
        reply("inputs")?;
        eprintln!(
            "vapor-grid: check Git and the server checkout. Expected a clean root at {expected}."
        );
        return Ok(1);
    }
    env::set_current_dir(check.path()?)?;
    if !crate::available(&check.command[0]) {
        reply("inputs")?;
        eprintln!("vapor-grid: the saved command is missing on the server's SSH path");
        return Ok(1);
    }
    let admission = queue::admit(&Job::named(id, &check)?)?;
    if admission != queue::Admission::Granted {
        if signature.is_some() && admission == queue::Admission::Paused {
            reply("paused")?;
        } else {
            reply("busy")?;
        }
        return Ok(75);
    }
    reply("prepared")?;
    let (_, confirm) = line(input, Instant::now() + 15 * SECOND)?;
    if confirm != "go" {
        return Ok(1);
    }
    ensure!(
        config::checks()?.get(id) == Some(&check) && revision(&check)? == expected,
        "remote check or checkout changed before launch"
    );
    env::set_current_dir(check.path()?)?;
    if signature.is_some() {
        let Some(mut child) = crate::program(&check.command, true, true)? else {
            return Ok(127);
        };
        reply("starting")?;
        let code = queue::spawn(&mut child, true)?;
        if code == 0 {
            ensure!(
                config::checks()?.get(id) == Some(&check) && revision(&check)? == expected,
                "remote check or checkout changed during execution"
            );
        }
        return Ok(code);
    }
    launch(&check.command, true, true)
}

fn ssh(host: &str) -> Result<Command> {
    ensure!(config::name(host, 253), "use an SSH host alias");
    ensure!(
        env::var("VAPOR_GRID_LOCAL").as_deref() != Ok("1"),
        "SSH disabled by VAPOR_GRID_LOCAL"
    );
    #[cfg(unix)]
    let mut cmd = Command::new("/usr/bin/ssh");
    #[cfg(windows)]
    let mut cmd = Command::new("ssh.exe");
    if let Some(path) = env::var_os("VAPOR_GRID_SSH_CONFIG") {
        ensure!(
            std::path::Path::new(&path).is_absolute(),
            "use an absolute SSH configuration path"
        );
        cmd.arg("-F").arg(path);
    }
    cmd.args([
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
        host,
    ]);
    Ok(cmd)
}

pub fn setup(host: &str) -> Result<i32> {
    let mut remote = Transport(ssh(host)?.arg("sh -s").stdin(Stdio::piped()).spawn()?);
    remote
        .0
        .stdin
        .take()
        .unwrap()
        .write_all(include_bytes!("../install.sh"))?;
    Ok(remote.0.wait()?.code().unwrap_or(1))
}

fn prepare(
    id: &str,
    c: &Check,
    host: &str,
    expected: Option<&str>,
    deadline: Instant,
) -> Result<(Transport, ChildStdout)> {
    let head = revision(c)?;
    ensure!(
        expected.is_none_or(|rev| rev == head),
        "the requested revision changed"
    );
    // Fixed remote commands only. Older installations use PATH. A dedicated
    // Linux account may have no profile in a noninteractive SSH session.
    const POSIX: &str = r#"if command -v vapor-grid >/dev/null 2>&1; then exec vapor-grid _peer; else exec "$HOME/.local/bin/vapor-grid" _peer; fi"#;
    for command in [POSIX, "vapor-grid _peer"] {
        ensure!(Instant::now() < deadline, "connection timed out");
        let mut proc = Transport(
            ssh(host)?
                .arg(command)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let input = proc.0.stdin.as_mut().unwrap();
        if expected.is_some() {
            writeln!(input, "grid2 {id} {head} {}", config::digest(&c.command))?;
        } else {
            writeln!(input, "grid1 {id} {head}")?;
        }
        let result = line(
            proc.0.stdout.take().unwrap(),
            deadline.min(Instant::now() + 20 * SECOND),
        );
        let Ok((stdout, reply)) = result else {
            // Windows SSH accounts can use cmd.exe as the default shell.
            if Instant::now() < deadline
                && command == POSIX
                && proc.0.try_wait()?.is_none_or(|s| s.code() != Some(255))
            {
                continue;
            }
            bail!(
                "cannot reach Grid. Check SSH access and run vapor-grid setup {host} for a new Linux server"
            );
        };
        match reply.as_str() {
            "prepared" => {}
            "paused" if expected.is_some() => bail!(Paused),
            "busy" => bail!(
                "{host} is busy or lacks space for this reservation. Check vapor-grid status there"
            ),
            "inputs" => {
                bail!("check approval, tools, and matching clean Git roots on {host} and here")
            }
            _ => bail!("unexpected SSH response from {host}"),
        }
        ensure!(
            revision(c)? == head && Instant::now() < deadline,
            "local checkout changed or the connection timed out"
        );
        return Ok((proc, stdout));
    }
    unreachable!()
}

pub fn probe(id: &str, c: &Check) -> Result<()> {
    let host = c
        .host
        .as_deref()
        .context("save a host with vapor-grid connect")?;
    let (mut proc, _stdout) = prepare(id, c, host, None, Instant::now() + 25 * SECOND)?;
    proc.0.stdin.take().unwrap().write_all(b"stop\n")?;
    Ok(())
}

pub fn attempt(
    id: &str,
    c: &Check,
    host: &str,
    expected: Option<&str>,
    deadline: Instant,
    commit: impl FnOnce() -> Result<bool>,
) -> Result<i32> {
    let (mut proc, stdout) = prepare(id, c, host, expected, deadline)?;
    ensure!(
        config::checks()?.get(id) == Some(c) && commit()?,
        "check changed or lane is busy"
    );
    eprintln!("vapor-grid: starting check {id} on {host}");
    // Never propagate a transport error back into the local queue after go.
    let run = || -> Result<i32> {
        proc.0.stdin.take().unwrap().write_all(b"go\n")?;
        let mut stdout = if expected.is_some() {
            let (stream, header) = line(stdout, Instant::now() + 15 * SECOND)?;
            ensure!(
                header == "starting",
                "missing remote launch acknowledgement"
            );
            stream
        } else {
            stdout
        };
        io::copy(&mut stdout, &mut io::stdout().lock())?;
        Ok(proc.0.wait()?.code().unwrap_or(255))
    };
    let code = run().unwrap_or(255);
    if code == 255 {
        eprintln!("vapor-grid: remote outcome unknown. Check the server before retrying.");
    }
    Ok(code)
}

#[test]
fn protocol_rejects_injected_and_truncated_input() {
    let head = "c".repeat(40);
    for s in [
        format!("grid1 x {head} command"),
        format!("grid1 -o {head}"),
        format!("grid1 x {head}a"),
        format!("grid1 ../x {head}"),
    ] {
        assert!(request(&s).is_err())
    }
    assert!(line(io::Cursor::new(vec![b'a'; 257]), Instant::now() + SECOND).is_err());
    assert!(line(io::Cursor::new(b"go"), Instant::now() + SECOND).is_err());
    assert!(request(&format!("grid1 web {head}")).is_ok());
    let sig = "f".repeat(64);
    assert_eq!(
        request(&format!("grid2 web {head} {sig}")).unwrap().2,
        Some(sig.as_str())
    );
    assert!(request(&format!("grid2 web {head} {head}")).is_err());
    assert!(request(&format!("grid1 web {head} {sig}")).is_err());
    assert!(request(&format!("grid2 web {head} {sig} exec")).is_err());
}

pub fn ready(c: &Check) -> Result<()> {
    revision(c)?;
    ensure!(
        crate::available(&c.command[0]),
        "cannot find the command in this checkout or on PATH"
    );
    Ok(())
}

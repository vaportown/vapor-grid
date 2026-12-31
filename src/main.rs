mod actions;
mod batch;
mod config;
mod history;
mod matrix;
mod peer;
mod plan;
mod platform;
mod queue;
mod tools;

use anyhow::{Context, Result, bail, ensure};
use config::Check;
use std::{
    env,
    path::Path,
    process::{self, Command, Stdio},
};

const HELP: &str = "Queue commands across terminals on macOS, Linux, and Windows.

vapor-grid run --lane web -- npm test
vapor-grid run [--mem GB] [--lane NAME] -- COMMAND
vapor-grid save NAME [--mem GB] [--lane NAME] -- COMMAND
vapor-grid check [NAME]                 List saved checks or run one
vapor-grid hosts                        List hosts without connecting
vapor-grid status                       Show capacity, hosts, and jobs
vapor-grid jobs                         List running and waiting jobs
vapor-grid plan [NAME]                  List batches or preview one offline
vapor-grid batch NAME                   Run approved checks in dependency order
vapor-grid history NAME                 Print recent batch results as JSON
vapor-grid matrix N                     Split a JSON case list into up to N jobs
vapor-grid shard N K -- COMMAND         Run shard K and write its JSON receipt
vapor-grid verify N                     Verify the inventory and shard receipts
vapor-grid actions OWNER/REPO WORKFLOW.yml RUN ATTEMPT [JOB ...]
                                        Wait for an exact GitHub push run

Use a trusted server with an SSH alias and a dedicated account
vapor-grid setup HOST                   Install Grid over SSH on Linux or macOS
vapor-grid allow NAME [OPTIONS] -- CMD  Approve a check in this Git checkout
vapor-grid connect HOST NAME [OPTIONS] -- CMD
                                        Test both checkouts and save the host
vapor-grid check --remote NAME          Run there once, with no local fallback

Checks use ~/.config/vapor-grid/checks.json. Save, allow, and connect use
the current folder and accept --mem and --lane. SSH requires a verified host
key and matching clean Git commits. Set VAPOR_GRID_LOCAL=1 to disable SSH.
https://vapor.town/docs/grid";

fn hosts() -> Result<()> {
    let system = if cfg!(windows) {
        "Windows"
    } else if cfg!(target_os = "macos") {
        "This Mac"
    } else {
        "Linux"
    };
    println!("local   {system}");
    let mut incoming = false;
    let mut peers = std::collections::BTreeSet::new();
    for (id, check) in config::checks()? {
        if check.accept {
            println!("accept  {id} (incoming check)");
            incoming = true;
        }
        if let Some(host) = check.host {
            peers.insert(host);
        }
    }
    let mut observers = std::collections::BTreeSet::new();
    for (_, batch) in batch::policies()? {
        batch.validate()?;
        for job in batch.jobs {
            peers.extend(job.on.into_keys().filter(|h| h != plan::LOCAL));
        }
        if let Some(a) = batch.actions {
            observers.insert((a.repo, a.workflow));
        }
    }
    if peers.is_empty() && !incoming && observers.is_empty() {
        println!("Remote checks are off.")
    }
    for host in peers {
        println!("remote  {host} (named checks)");
    }
    for (repo, workflow) in observers {
        println!("observe {repo} {workflow} (GitHub Actions)");
    }
    Ok(())
}

#[cfg(windows)]
fn executable_at(tool: &str, root: &Path) -> Option<std::path::PathBuf> {
    let path = Path::new(tool);
    let dirs = if path.components().count() > 1 {
        vec![std::path::PathBuf::new()]
    } else {
        env::split_paths(&env::var_os("PATH")?).collect()
    };
    for d in dirs {
        let candidate = root.join(d).join(path);
        if path.extension().is_some() && candidate.is_file() {
            return Some(candidate);
        }
        for ext in [".exe", ".com", ".bat", ".cmd"] {
            let mut p = candidate.as_os_str().to_owned();
            p.push(ext);
            let p = std::path::PathBuf::from(p);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

fn available(tool: &str) -> bool {
    executable_at(tool, Path::new(".")).is_some()
}

#[cfg(unix)]
fn executable_at(tool: &str, root: &Path) -> Option<std::path::PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let ok = |p: &Path| {
        p.metadata()
            .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
    };
    if tool.contains('/') {
        let path = root.join(tool);
        return ok(&path).then_some(path);
    }
    env::split_paths(&env::var_os("PATH").unwrap_or_default())
        .map(|p| root.join(p).join(tool))
        .find(|p| ok(p))
}

fn program(cmd: &[String], reserved: bool, incoming: bool) -> Result<Option<Command>> {
    #[cfg(windows)]
    let mut child = {
        let Some(path) = executable_at(&cmd[0], Path::new(".")) else {
            eprintln!("vapor-grid: cannot find {} on PATH", cmd[0]);
            return Ok(None);
        };
        if path
            .extension()
            .is_some_and(|s| s.eq_ignore_ascii_case("cmd") || s.eq_ignore_ascii_case("bat"))
        {
            ensure!(
                !cmd[1..]
                    .iter()
                    .any(|arg| arg.contains(['&', '|', '<', '>', '^', '%', '!', '\r', '\n', '"'])),
                "use a native executable for arguments with shell characters"
            );
        }
        Command::new(path)
    };
    #[cfg(unix)]
    let mut child = Command::new(&cmd[0]);
    child.args(&cmd[1..]);
    if reserved {
        child.env("VAPOR_GRID_HELD", process::id().to_string());
    }
    if incoming {
        child.stdin(Stdio::null());
    }
    Ok(Some(child))
}

fn launch(cmd: &[String], reserved: bool, incoming: bool) -> Result<i32> {
    let Some(mut child) = program(cmd, reserved, incoming)? else {
        return Ok(127);
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = child.exec();
        eprintln!("vapor-grid: cannot run {} ({error})", cmd[0]);
        Ok(if error.kind() == std::io::ErrorKind::NotFound {
            127
        } else {
            126
        })
    }
    #[cfg(windows)]
    queue::spawn(&mut child, reserved)
}

fn check(args: &[String]) -> Result<i32> {
    let mut checks = config::checks()?;
    let (force, id) = match args {
        [] => {
            if checks.is_empty() {
                println!("No saved checks. See https://vapor.town/docs/grid#checks")
            }
            for (id, c) in checks {
                let role = if c.accept {
                    "accept incoming"
                } else {
                    c.host.as_deref().unwrap_or("local")
                };
                println!(
                    "{id}  {} GB  lane {}  {role}",
                    c.mem,
                    c.lane.as_deref().unwrap_or(&id)
                );
            }
            return Ok(0);
        }
        [id] => (false, id),
        [option, id] if option == "--remote" => (true, id),
        _ => bail!("use vapor-grid check [--remote] NAME"),
    };
    let c = checks
        .remove(id)
        .context("choose a saved name from vapor-grid check")?;
    env::set_current_dir(c.path()?).context("cannot find the saved working folder")?;
    let remote = c.host.is_some() && env::var("VAPOR_GRID_LOCAL").as_deref() != Ok("1");
    ensure!(
        !force || remote,
        "check needs a configured host and VAPOR_GRID_LOCAL unset"
    );
    queue::run(
        queue::Job::named(id, &c)?,
        &c.command,
        remote.then_some((id, &c)),
        force,
    )
}

fn command(action: &str, mut args: &[String]) -> Result<i32> {
    let mut next = || -> Result<String> {
        let (arg, rest) = args
            .split_first()
            .context("missing name or host. See vapor-grid --help")?;
        args = rest;
        Ok(arg.clone())
    };
    let host = if action == "connect" {
        Some(next()?)
    } else {
        None
    };
    let id = if action != "run" { Some(next()?) } else { None };
    let mut mem = None;
    let mut lane = None;
    while let [flag, value, rest @ ..] = args {
        match flag.as_str() {
            "--mem" => {
                let gb = value.parse::<f64>()?;
                ensure!(gb.is_finite() && gb > 0., "use a positive number of GB");
                mem = Some(gb);
            }
            "--lane" => {
                ensure!(
                    config::lane(value, 80),
                    "use up to 80 letters, digits, dots, underscores, or hyphens"
                );
                lane = Some(value.clone());
            }
            _ => break,
        }
        args = rest;
    }
    let Some((sep, cmd)) = args.split_first() else {
        bail!("use -- COMMAND [ARG...]")
    };
    ensure!(
        sep == "--" && cmd.first().is_some_and(|s| !s.is_empty()),
        "use -- COMMAND [ARG...]. See vapor-grid --help"
    );
    let Some(id) = id else {
        return queue::run(tools::describe(cmd, mem, lane)?, cmd, None, false);
    };
    let check = Check {
        cwd: env::current_dir()?,
        command: cmd.to_vec(),
        lane,
        mem: mem.unwrap_or(2.),
        host,
        accept: action == "allow",
    };
    check.validate(&id)?;
    if check.accept {
        peer::ready(&check)?;
    }
    if let Some(host) = &check.host {
        peer::probe(&id, &check)?;
        println!("Matched {id} on {host}. No command ran.");
    }
    config::save(&id, check)?;
    println!("Saved {id}. See vapor-grid check.");
    Ok(0)
}

fn run() -> Result<i32> {
    let args: Vec<_> = env::args_os()
        .skip(1)
        .map(|s| {
            s.into_string()
                .map_err(|_| anyhow::anyhow!("use UTF-8 arguments"))
        })
        .collect::<Result<_>>()?;
    let action = args.first().map(String::as_str).unwrap_or("help");
    match action {
        "-h" | "--help" | "help" => println!("{HELP}"),
        "--version" | "-V" => println!("vapor-grid {}", env!("CARGO_PKG_VERSION")),
        "hosts" if args.len() == 1 => hosts()?,
        "status" | "jobs" if args.len() == 1 => queue::status(action == "jobs")?,
        "setup" if args.len() == 2 => return peer::setup(&args[1]),
        "check" => return check(&args[1..]),
        "actions" => return actions::run(&args[1..]),
        "shard" => return matrix::shard(&args[1..]),
        "matrix" | "verify" if args.len() == 2 => return matrix::run(&args[1], action == "verify"),
        "plan" if args.len() == 1 => {
            let policies = batch::policies()?;
            if policies.is_empty() {
                println!("No batches. See ~/.config/vapor-grid/batches.json.");
            }
            for (name, batch) in policies {
                ensure!(config::name(&name, 80), "invalid batch name");
                batch.validate()?;
                let noun = if batch.jobs.len() == 1 {
                    "check"
                } else {
                    "checks"
                };
                println!("{name} ({} {noun})", batch.jobs.len());
            }
        }
        "plan" | "batch" if args.len() == 2 => return batch::run(&args[1], action == "plan"),
        "history" if args.len() == 2 => history::show(&args[1])?,
        "_unit" => return batch::unit(&args[1..]),
        "_peer" if args.len() == 1 => return peer::accept(),
        "files" => bail!(
            "Mac source copies use the optional Python wrappers. See https://vapor.town/docs/grid#remote"
        ),
        "run" | "save" | "connect" | "allow" => return command(action, &args[1..]),
        _ => bail!("check the command and arguments with vapor-grid --help"),
    }
    Ok(0)
}

fn main() {
    process::exit(run().unwrap_or_else(|err| {
        eprintln!("vapor-grid: {err:#}");
        2
    }))
}

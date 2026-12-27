use crate::{
    config::{self, Check},
    launch, peer,
    platform::{self, Capacity},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    env, fs,
    io::{ErrorKind, Write},
    process, thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[derive(Deserialize, Default)]
struct Settings {
    pool_gb: Option<f64>,
    max_wait: Option<f64>,
}
fn settings() -> Result<(f64, Duration)> {
    let c: Settings = match fs::read(config::folder()?.join("config.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == ErrorKind::NotFound => Settings::default(),
        Err(e) => return Err(e.into()),
    };
    fn read(key: &str, default: f64) -> Result<f64> {
        match env::var(key) {
            Ok(s) if !s.is_empty() => Ok(s.parse()?),
            _ => Ok(default),
        }
    }
    let pool = read("VAPOR_GRID_POOL_GB", c.pool_gb.unwrap_or(20.))?;
    ensure!(pool.is_finite() && pool > 0., "invalid pool_gb");
    let wait =
        Duration::try_from_secs_f64(read("VAPOR_GRID_MAX_WAIT", c.max_wait.unwrap_or(900.))?)?;
    Ok((pool, wait))
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Job {
    pid: u32,
    start: Option<u64>,
    pub mem: f64,
    key: Option<String>,
    label: String,
    since: f64,
    #[serde(default)]
    managed: bool,
    #[serde(rename = "where", default, skip_serializing_if = "Option::is_none")]
    location: Option<String>,
}
impl Job {
    pub fn new(mem: f64, key: Option<String>, label: String) -> Self {
        let pid = process::id();
        Self {
            pid,
            start: platform::started(pid),
            mem,
            key,
            label,
            since: now(),
            managed: true,
            location: None,
        }
    }
    pub fn named(id: &str, c: &Check) -> Result<Self> {
        Ok(Self::new(
            c.mem,
            Some(format!("lane:{}", c.lane.as_deref().unwrap_or(id))),
            format!("check {id} in {}", c.path()?.display()),
        ))
    }
    fn alive(&self) -> bool {
        platform::started(self.pid)
            .is_some_and(|t| t == 0 || self.start.is_none_or(|s| s == 0 || s == t))
    }
    fn remote(&self) -> bool {
        self.location.as_deref() == Some("remote")
    }
    fn log(&self) {
        let Ok(dir) = platform::state() else { return };
        let path = dir.join("log.jsonl");
        if path.symlink_metadata().is_ok_and(|m| !m.is_file()) {
            return;
        }
        if path.metadata().is_ok_and(|m| m.len() > 2_000_000) {
            let _ = fs::rename(&path, dir.join("log.jsonl.1"));
        }
        if let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(path) {
            let _ = writeln!(
                file,
                "{}",
                serde_json::json!({"t":now(),"mem":self.mem,"waited":now()-self.since,"label":self.label})
            );
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    running: Vec<Job>,
    waiting: Vec<Job>,
}
fn change<T>(edit: impl FnOnce(&mut State) -> T) -> Result<T> {
    let dir = platform::state()?;
    config::directory(&dir, true)?;
    let _guard = config::lock(&dir.join("lock"))?;
    let path = dir.join("state.json");
    let mut state: State = match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == ErrorKind::NotFound => State::default(),
        Err(e) => return Err(e.into()),
    };
    state.running.retain(Job::alive);
    state.waiting.retain(Job::alive);
    let value = edit(&mut state);
    config::atomic(&path, &serde_json::to_vec(&state)?)?;
    Ok(value)
}

impl State {
    fn same_lane(&self, job: &Job) -> bool {
        job.key.is_some()
            && self
                .running
                .iter()
                .chain(self.waiting.iter().take_while(|j| j.pid != job.pid))
                .any(|j| j.key == job.key)
    }
    fn may_start(&self, pid: u32, pool: f64) -> bool {
        let mut used: f64 = self.running.iter().map(|j| j.mem).sum();
        let mut busy = self.running.iter().any(|j| !j.remote());
        let mut keys: std::collections::HashSet<_> =
            self.running.iter().filter_map(|j| j.key.as_ref()).collect();
        for j in &self.waiting {
            if j.key.as_ref().is_some_and(|k| !keys.insert(k)) {
                if j.pid == pid {
                    return false;
                }
                continue;
            }
            let fits = !busy || used + j.mem <= pool;
            if j.pid == pid {
                return fits;
            }
            if fits {
                used += j.mem;
                busy = true;
            } else if now() - j.since > 180. {
                return false;
            }
        }
        false
    }
    fn enqueue(&mut self, job: &Job) {
        if !self.waiting.iter().any(|j| j.pid == job.pid) {
            self.waiting.push(job.clone());
        }
    }
    fn remove(&mut self, job: &Job) {
        self.waiting.retain(|j| j.pid != job.pid);
    }
    fn start(&mut self, job: &Job) {
        self.remove(job);
        let mut entry = job.clone();
        entry.since = now();
        self.running.push(entry);
    }
}

pub fn admit(job: &Job) -> Result<bool> {
    let capacity = Capacity::read(settings()?.0);
    if capacity.paused || job.mem > capacity.pool || capacity.free.is_some_and(|f| job.mem > f) {
        return Ok(false);
    }
    change(|s| {
        s.enqueue(job);
        if s.may_start(job.pid, capacity.pool) {
            s.start(job);
            true
        } else {
            s.remove(job);
            false
        }
    })
}

fn commit(job: &Job, deadline: Instant) -> Result<bool> {
    change(|s| {
        if Instant::now() >= deadline
            || s.same_lane(job)
            || s.running.iter().any(Job::remote)
            || !s.waiting.iter().any(|j| j.pid == job.pid)
        {
            return false;
        }
        let mut remote = job.clone();
        remote.location = Some("remote".into());
        remote.mem = 0.;
        s.start(&remote);
        true
    })
}

pub fn run(job: Job, cmd: &[String], target: Option<(&str, &Check)>, force: bool) -> Result<i32> {
    let held = env::var("VAPOR_GRID_HELD")
        .ok()
        .and_then(|s| s.parse().ok())
        .and_then(platform::started)
        .is_some();
    if held || env::var("VAPOR_GRID").as_deref() == Ok("0") {
        ensure!(
            !force,
            "cannot request a remote run while the queue is disabled or inside a job"
        );
        return launch(cmd, false, false);
    }
    let (pool, mut limit) = settings()?;
    if force {
        limit = Duration::from_secs(25)
    } else if job.label.starts_with("swiftc ") {
        limit = limit.min(Duration::from_secs(120))
    }
    let deadline = Instant::now()
        .checked_add(limit)
        .context("max_wait is too large")?;
    let mut retry = Instant::now();
    let mut first = true;
    loop {
        let capacity = Capacity::read(pool);
        let (go, same, probe, expired) = change(|s| {
            s.enqueue(&job);
            let same = s.same_lane(&job);
            let expired = Instant::now() >= deadline;
            let go = !force
                && (!expired || (first && limit.is_zero()))
                && !capacity.paused
                && s.may_start(job.pid, capacity.pool);
            let probe = !same && !s.running.iter().any(Job::remote);
            if go {
                s.start(&job)
            } else if expired || (force && !probe) {
                s.remove(&job)
            }
            (go, same, probe, expired)
        })?;
        if go {
            job.log();
            return launch(cmd, true, false);
        }
        if !expired
            && probe
            && Instant::now() >= retry
            && let Some((name, check)) = target
        {
            // attempt returns an error only before committing. A committed
            // transport, even a broken one, always produces an exit status.
            match peer::attempt(name, check, deadline, || commit(&job, deadline)) {
                Ok(code) => return Ok(code),
                Err(e) => {
                    eprintln!("vapor-grid: {e:#}");
                    retry = Instant::now() + Duration::from_secs(25);
                    if force {
                        change(|s| s.remove(&job))?;
                        return Ok(75);
                    }
                }
            }
        }
        let reason = if same {
            "lane is busy"
        } else if force {
            "remote slot is busy"
        } else if capacity.paused {
            "capacity is low or unknown"
        } else {
            "memory is reserved"
        };
        if expired || force {
            eprintln!("vapor-grid: did not start ({reason}). Check vapor-grid status.");
            return Ok(75);
        }
        if first {
            eprintln!("vapor-grid: waiting ({reason}). Check vapor-grid status.");
        }
        first = false;
        thread::sleep(
            Duration::from_millis(1500).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}

#[cfg(windows)]
pub fn spawn(cmd: &mut process::Command, reserved: bool) -> Result<i32> {
    if !reserved {
        return Ok(cmd.status()?.code().unwrap_or(1));
    }
    let mut child = None;
    let result = change(|s| {
        let proc = cmd.spawn()?;
        if let Some(j) = s.running.iter_mut().find(|j| j.pid == process::id()) {
            j.pid = proc.id();
            j.start = platform::started(j.pid);
        }
        child = Some(proc);
        std::io::Result::Ok(())
    });
    if let Some(mut child) = child {
        if result.is_err() {
            eprintln!("vapor-grid: waiting for the command after a queue write failed");
        }
        return Ok(child.wait()?.code().unwrap_or(1));
    }
    result??;
    unreachable!()
}

pub fn status(jobs_only: bool) -> Result<()> {
    let (running, waiting) = change(|s| (s.running.clone(), s.waiting.clone()))?;
    if !jobs_only {
        let c = Capacity::read(settings()?.0);
        println!(
            "{} of {:.2} GB reserved. Local starts {}.",
            running.iter().map(|j| j.mem).sum::<f64>(),
            c.pool,
            if c.paused {
                "paused"
            } else {
                "subject to reservations"
            }
        );
        if let Some(p) = c.pressure {
            println!(
                "{} {:.0}%",
                if cfg!(target_os = "macos") {
                    "Compressed memory"
                } else {
                    "Memory in use"
                },
                p * 100.
            );
        }
        if let Some(l) = c.load {
            println!(
                "{} {l:.2}",
                if cfg!(windows) {
                    "CPU use"
                } else {
                    "Load per core"
                }
            );
        }
        if let Some(f) = c.free {
            println!("{f:.2} GB available for incoming checks");
        }
        crate::hosts()?;
    }
    if running.is_empty() && waiting.is_empty() {
        println!("No running or waiting jobs.")
    }
    for (state, jobs) in [("running", running), ("waiting", waiting)] {
        for j in jobs {
            println!(
                "{state}  {} GB  pid {}  {}  {}",
                j.mem,
                j.pid,
                j.location.as_deref().unwrap_or("local"),
                j.label
            );
        }
    }
    Ok(())
}

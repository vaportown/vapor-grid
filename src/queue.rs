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
    disk_reserve_gib: Option<u32>,
    disk_per_job_gib: Option<u32>,
    #[serde(default)]
    remote_slots: std::collections::BTreeMap<String, usize>,
}

pub struct Limits {
    pool: f64,
    pub wait: Duration,
    settings: Settings,
}

impl Limits {
    pub fn slots(&self, host: &str) -> usize {
        self.settings.remote_slots.get(host).copied().unwrap_or(1)
    }
    fn disk_at(&self, folder: &std::path::Path) -> Option<Disk> {
        self.settings.disk_reserve_gib.map(|reserve| Disk {
            free: fs2::available_space(folder).ok(),
            reserve,
            per_job: self.settings.disk_per_job_gib.unwrap_or(0),
            sampled: Instant::now(),
        })
    }
    fn disk(&self) -> Option<Disk> {
        self.disk_at(std::path::Path::new("."))
    }
}

struct Disk {
    free: Option<u64>,
    reserve: u32,
    per_job: u32,
    sampled: Instant,
}
impl Disk {
    fn slots(&self) -> u64 {
        let Some(free) = self
            .free
            .filter(|_| self.sampled.elapsed() <= Duration::from_secs(5))
        else {
            return 0;
        };
        let Some(usable) = (free >> 30).checked_sub(self.reserve.into()) else {
            return 0;
        };
        usable.checked_div(self.per_job.into()).unwrap_or(u64::MAX)
    }

    fn fits(&self, state: &State) -> bool {
        let count = 1 + state.running.iter().filter(|j| !j.remote()).count() as u64;
        self.slots() >= count
    }
}

pub fn settings() -> Result<Limits> {
    let c: Settings = match config::private_bytes(&config::folder()?, "config.json") {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|err| err.kind() == ErrorKind::NotFound) =>
        {
            Settings::default()
        }
        Err(e) => return Err(e),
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
    ensure!(
        c.disk_per_job_gib.is_none() || c.disk_reserve_gib.is_some(),
        "set disk_reserve_gib with disk_per_job_gib"
    );
    ensure!(
        c.remote_slots
            .iter()
            .all(|(h, n)| config::name(h, 253) && (1..=32).contains(n)),
        "invalid remote_slots"
    );
    Ok(Limits {
        pool,
        wait,
        settings: c,
    })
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    disk: Option<(u64, f64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<String>,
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
            peer: None,
            disk: None,
            output: None,
            attempt: None,
        }
    }
    pub fn named(id: &str, c: &Check) -> Result<Self> {
        let folder = c.path()?;
        let mut job = crate::tools::describe_at(&c.command, Some(c.mem), None, &folder);
        job.output = job.key.take();
        job.key = Some(format!("lane:{}", c.lane.as_deref().unwrap_or(id)));
        job.label = format!("check {id} in {}", folder.display());
        Ok(job)
    }
    fn for_peer(&self, host: &str) -> Self {
        let mut remote = self.clone();
        // The receiver locks its own output. Logical lanes span destinations.
        remote.output = None;
        remote.location = Some("remote".into());
        remote.peer = Some(host.into());
        remote.mem = 0.;
        remote
    }
    fn alive(&self) -> bool {
        platform::started(self.pid)
            .is_some_and(|t| t == 0 || self.start.is_none_or(|s| s == 0 || s == t))
    }
    fn remote(&self) -> bool {
        self.location.as_deref() == Some("remote")
    }
    fn sample(&mut self, disk: Option<&Disk>) {
        self.disk = disk.map(|d| (d.slots(), now() - d.sampled.elapsed().as_secs_f64()));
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
fn live(path: &std::path::Path) -> Result<State> {
    let mut state: State = match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == ErrorKind::NotFound => State::default(),
        Err(e) => return Err(e.into()),
    };
    state.running.retain(Job::alive);
    state.waiting.retain(Job::alive);
    Ok(state)
}

fn change<T>(edit: impl FnOnce(&mut State) -> T) -> Result<T> {
    let dir = platform::state()?;
    config::directory(&dir, true)?;
    let _guard = config::lock(&dir.join("lock"))?;
    let path = dir.join("state.json");
    let mut state = live(&path)?;
    let value = edit(&mut state);
    config::atomic(&path, &serde_json::to_vec(&state)?)?;
    Ok(value)
}

// A prediction never reserves a slot. Workers repeat admission under the lock.
pub struct View {
    state: State,
    original: usize,
    capacity: Capacity,
    disk: Option<Disk>,
}

impl View {
    pub fn read(limits: &Limits, folder: &std::path::Path) -> Result<Self> {
        let dir = platform::state()?;
        config::directory(&dir, true)?;
        let capacity = Capacity::read(limits.pool);
        let disk = limits.disk_at(folder);
        let _guard = config::lock(&dir.join("lock"))?;
        let state = live(&dir.join("state.json"))?;
        Ok(Self {
            original: state.running.len(),
            state,
            capacity,
            disk,
        })
    }

    // Temporarily remove this coordinator's reservations from a prediction.
    // Its planner accounts for their release times. Keep every other batch,
    // every untagged job, and all earlier waiters in the capacity reading.
    pub fn project(&mut self, attempt: &str) -> Vec<Job> {
        self.state
            .running
            .extract_if(.., |job| job.attempt.as_deref() == Some(attempt))
            .collect()
    }

    pub fn restore(&mut self, jobs: Vec<Job>) {
        self.state.running.extend(jobs);
        debug_assert_eq!(self.state.running.len(), self.original);
    }

    pub fn local_capacity(&self) -> crate::plan::LocalCapacity {
        let mut gb = self.capacity.admission_pool();
        let mut slots = self.disk.as_ref().map_or(u64::MAX, Disk::slots);
        for job in self.state.running.iter().filter(|j| !j.remote()) {
            gb -= job.mem;
            slots = slots.saturating_sub(1);
        }
        crate::plan::LocalCapacity {
            gb,
            slots,
            ..Default::default()
        }
    }

    pub fn refusal(&mut self, job: &Job, host: &str, limits: &Limits) -> Option<&'static str> {
        if host != crate::plan::LOCAL {
            if self.state.same_lane(&job.for_peer(host)) {
                return Some("lane");
            }
            return (!self.state.peer_free(host, limits.slots(host))).then_some("remote slots");
        }
        if self.state.same_lane(job) {
            return Some("lane");
        }
        if self.capacity.paused {
            return Some("pressure");
        }
        if self.disk.as_ref().is_some_and(|d| !d.fits(&self.state)) {
            return Some("disk");
        }
        if job.mem > self.capacity.admission_pool() {
            return Some("memory");
        }
        let mut proposed = job.clone();
        proposed.sample(self.disk.as_ref());
        self.state.waiting.push(proposed);
        let ok = self
            .state
            .may_start(job.pid, self.capacity.admission_pool(), now);
        self.state.waiting.pop();
        (!ok).then_some("reservations")
    }
    pub fn reserve(&mut self, job: &Job, host: &str) {
        self.state.running.push(if host == crate::plan::LOCAL {
            job.clone()
        } else {
            job.for_peer(host)
        });
    }
    pub fn reset(&mut self) {
        self.state.running.truncate(self.original);
    }
}

// Store exact keys on disk as before. A Cargo clean without a profile
// claims every profile under its target, including custom profiles.
#[derive(Default)]
struct Reservations<'a> {
    exact: std::collections::HashSet<&'a str>,
    targets: std::collections::HashSet<&'a str>,
    whole: std::collections::HashSet<&'a str>,
}

impl<'a> Reservations<'a> {
    // Even a blocked waiter reserves its full scope against later jobs.
    fn reserve(&mut self, job: &'a Job) -> bool {
        let mut free = true;
        for key in [&job.key, &job.output].into_iter().flatten() {
            free &= self.reserve_key(key);
        }
        free
    }

    fn reserve_key(&mut self, key: &'a str) -> bool {
        let free = self.exact.insert(key);
        let Some((target, profile)) = key.strip_prefix("cargo:").and_then(|s| s.rsplit_once(':'))
        else {
            return free;
        };
        let unused = self.targets.insert(target);
        if profile == "*" {
            self.whole.insert(target);
            unused
        } else {
            free && !self.whole.contains(target)
        }
    }
}

impl State {
    fn peer_free(&self, host: &str, slots: usize) -> bool {
        // Old entries do not identify the destination. Respect their exclusion.
        !self.running.iter().any(|j| j.remote() && j.peer.is_none())
            && self
                .running
                .iter()
                .filter(|j| j.remote() && j.peer.as_deref() == Some(host))
                .count()
                < slots
    }

    fn running_reservations(&self) -> Reservations<'_> {
        let mut reservations = Reservations::default();
        for job in &self.running {
            reservations.reserve(job);
        }
        reservations
    }

    fn same_lane(&self, job: &Job) -> bool {
        let mut reservations = self.running_reservations();
        for earlier in self.waiting.iter().take_while(|j| j.pid != job.pid) {
            reservations.reserve(earlier);
        }
        !reservations.reserve(job)
    }
    fn may_start(&self, pid: u32, pool: f64, now: impl Fn() -> f64) -> bool {
        let mut used: f64 = self.running.iter().map(|j| j.mem).sum();
        let mut local = self.running.iter().filter(|j| !j.remote()).count() as u64;
        let mut reservations = self.running_reservations();
        for j in &self.waiting {
            if !reservations.reserve(j) {
                if j.pid == pid {
                    return false;
                }
                continue;
            }
            // Model the jobs ahead as if they started in order. Otherwise a
            // faster polling newcomer can take the last available disk slot.
            let slots = match j.disk {
                Some((limit, when)) if (0.0..=5.).contains(&(now() - when)) => limit,
                Some(_) => 0,
                None => u64::MAX,
            };
            if slots == 0 && j.pid != pid {
                continue;
            }
            let fits = (local == 0 || used + j.mem <= pool) && local < slots;
            if j.pid == pid {
                return fits;
            }
            if fits {
                used += j.mem;
                local += 1;
                if local == slots {
                    return false;
                }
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
    fn sample(&mut self, job: &Job, disk: Option<&Disk>) {
        self.enqueue(job);
        if let Some(waiting) = self.waiting.iter_mut().find(|j| j.pid == job.pid) {
            waiting.sample(disk);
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

#[derive(PartialEq)]
pub enum Admission {
    Granted,
    Busy,
    Paused,
}

pub fn admit(job: &Job) -> Result<Admission> {
    let limits = settings()?;
    let capacity = Capacity::read(limits.pool);
    if capacity.paused {
        return Ok(Admission::Paused);
    }
    if job.mem > capacity.admission_pool() {
        return Ok(Admission::Busy);
    }
    let disk = limits.disk();
    change(|s| {
        s.sample(job, disk.as_ref());
        if disk.as_ref().is_none_or(|d| d.fits(s))
            && s.may_start(job.pid, capacity.admission_pool(), now)
        {
            s.start(job);
            Admission::Granted
        } else {
            s.remove(job);
            Admission::Busy
        }
    })
}

fn commit(job: &Job, host: &str, slots: usize, deadline: Instant) -> Result<bool> {
    change(|s| {
        let remote = job.for_peer(host);
        if Instant::now() >= deadline
            || s.same_lane(&remote)
            || !s.peer_free(host, slots)
            || !s.waiting.iter().any(|j| j.pid == job.pid)
        {
            return false;
        }
        s.start(&remote);
        true
    })
}

pub fn try_remote(job: &Job, host: &str, deadline: Instant) -> Result<bool> {
    let slots = settings()?.slots(host);
    change(|s| s.enqueue(job))?;
    commit(job, host, slots, deadline)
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
    let limits = settings()?;
    let mut limit = limits.wait;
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
        let capacity = Capacity::read(limits.pool);
        // A stat on a mounted volume can block. Never hold the queue lock here.
        let disk = limits.disk();
        let (go, same, probe, expired, disk_ok) = change(|s| {
            s.sample(&job, disk.as_ref());
            let same = s.same_lane(&job);
            let disk_ok = disk.as_ref().is_none_or(|d| d.fits(s));
            let expired = Instant::now() >= deadline;
            let go = !force
                && (!expired || (first && limit.is_zero()))
                && !capacity.paused
                && disk_ok
                && s.may_start(job.pid, capacity.admission_pool(), now);
            let probe = target
                .and_then(|(_, c)| c.host.as_deref())
                .is_some_and(|host| {
                    !s.same_lane(&job.for_peer(host)) && s.peer_free(host, limits.slots(host))
                });
            if go {
                s.start(&job)
            } else if expired || (force && !probe) {
                s.remove(&job)
            }
            (go, same, probe, expired, disk_ok)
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
            let host = check.host.as_deref().context("missing SSH destination")?;
            match peer::attempt(name, check, host, None, deadline, || {
                commit(&job, host, limits.slots(host), deadline)
            }) {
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
        } else if !disk_ok {
            "insufficient or unknown disk space"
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
        let limits = settings()?;
        let c = Capacity::read(limits.pool);
        if let Some(d) = limits.disk() {
            println!(
                "Disk reserve {} GiB plus {} GiB per local job. Free space in this folder {}.",
                d.reserve,
                d.per_job,
                d.free
                    .map(|v| format!("{} GiB", v >> 30))
                    .unwrap_or_else(|| "unknown".to_owned())
            );
        }
        println!(
            "{} of {:.2} GB reserved. Local starts {}.",
            running.iter().fold(0.0, |total, job| total + job.mem),
            c.admission_pool(),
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
                j.peer
                    .as_deref()
                    .or(j.location.as_deref())
                    .unwrap_or("local"),
                j.label
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cargo(args: &str, pid: u32, lane: Option<&str>) -> Job {
        let argv = std::iter::once("cargo")
            .chain(args.split_whitespace())
            .map(String::from)
            .collect::<Vec<_>>();
        let mut job = crate::tools::describe(&argv, Some(1.0), lane.map(String::from)).unwrap();
        job.pid = pid;
        job
    }

    fn job(pid: u32, mem: f64) -> Job {
        Job {
            pid,
            start: None,
            mem,
            key: None,
            label: format!("job {pid}"),
            since: 1_000.,
            managed: true,
            location: None,
            peer: None,
            disk: None,
            output: None,
            attempt: None,
        }
    }

    #[test]
    fn a_new_arrival_cannot_take_the_last_disk_slot_from_an_older_waiter() {
        let mut state = State::default();
        let mut earlier = job(1, 2.);
        let mut later = job(2, 1.);
        earlier.disk = Some((1, 1000.));
        later.disk = Some((3, 1000.));
        state.enqueue(&earlier);
        state.enqueue(&later);
        assert!(state.may_start(1, 10., || 1000.));
        assert!(!state.may_start(2, 10., || 1000.));
        state.waiting[0].disk = Some((3, 1000.));
        state.waiting[1].disk = Some((1, 1000.));
        assert!(!state.may_start(2, 10., || 1000.));
        state.waiting[0].disk = Some((0, 1000.));
        assert!(state.may_start(2, 10., || 1000.));
        state.waiting[0].disk = Some((1, 990.));
        assert!(state.may_start(2, 10., || 1000.));
        state.waiting[0].disk = Some((2, 1000.));
        state.waiting[1].disk = Some((2, 1000.));
        assert!(state.may_start(2, 10., || 1000.));
        state.waiting[1].disk = Some((4, 1000.));
        let mut third = job(3, 1.);
        third.disk = Some((4, 1000.));
        state.enqueue(&third);
        assert!(state.may_start(3, 10., || 1000.));
    }

    #[test]
    fn remote_limits_are_per_destination_and_legacy_entries_are_conservative() {
        let mut state = State::default();
        let mut entry = job(1, 0.);
        entry.location = Some("remote".into());
        state.running.push(entry);
        assert!(!state.peer_free("north", 2));
        state.running[0].peer = Some("west".into());
        assert!(state.peer_free("north", 1));
        assert!(state.peer_free("west", 2));
        assert!(!state.peer_free("west", 1));
        assert!(!state.running[0].peer.as_ref().unwrap().is_empty());
    }

    #[test]
    fn predictions_only_omit_this_attempt_and_restore_all_live_exclusions() {
        let mut mine = job(1, 1.);
        mine.attempt = Some("mine".into());
        let mut other = job(2, 2.);
        other.attempt = Some("other".into());
        let mut view = View {
            original: 4,
            state: State {
                running: vec![mine.clone(), mine.for_peer("west"), other, job(3, 1.)],
                waiting: vec![job(4, 0.5)],
            },
            capacity: Capacity {
                pool: 5.,
                free: None,
                pressure: None,
                paused: false,
                load: None,
            },
            disk: Some(Disk {
                free: Some(144 << 30),
                reserve: 64,
                per_job: 20,
                sampled: Instant::now(),
            }),
        };
        for _ in 0..3 {
            let held = view.project("mine");
            assert_eq!(view.local_capacity().gb, 2.);
            assert_eq!(view.local_capacity().slots, 2);
            assert_eq!(view.state.waiting.len(), 1);
            assert!(view.state.peer_free("west", 1));
            view.restore(held);
            assert_eq!(view.local_capacity().gb, 1.);
            assert_eq!(view.local_capacity().slots, 1);
            assert!(!view.state.peer_free("west", 1));
            view.reserve(&job(5, 0.1), "local");
            view.reset();
        }
    }

    #[test]
    fn one_reading_of_free_memory_cannot_back_two_reservations() {
        let mut view = View {
            original: 0,
            state: State::default(),
            capacity: Capacity {
                pool: 9.6,
                free: Some(2.0),
                pressure: Some(0.875),
                paused: false,
                load: Some(0.2),
            },
            disk: None,
        };
        let limits = Limits {
            pool: 16.,
            wait: Duration::from_secs(30),
            settings: Settings::default(),
        };
        let first = job(1, 1.5);
        assert_eq!(view.refusal(&first, "local", &limits), None);
        view.reserve(&first, "local");
        assert_eq!(view.local_capacity().gb, 0.5);
        assert_eq!(
            view.refusal(&job(2, 1.5), "local", &limits),
            Some("reservations")
        );
        assert_eq!(view.refusal(&job(2, 0.5), "local", &limits), None);
    }

    #[test]
    fn disk_charges_local_running_jobs_and_the_new_job_once() {
        let mut disk = Disk {
            free: Some(112 << 30),
            reserve: 64,
            per_job: 24,
            sampled: Instant::now(),
        };
        let mut state = State::default();
        state.running.push(job(1, 1.));
        let mut remote = job(2, 0.);
        remote.location = Some("remote".into());
        state.running.push(remote);
        assert!(disk.fits(&state));
        state.running.push(job(3, 1.));
        assert!(!disk.fits(&state));
        disk.free = Some(136 << 30);
        assert!(disk.fits(&state));
        disk.free = None;
        assert!(!disk.fits(&state));
    }

    #[test]
    fn capacity_includes_the_jobs_ahead_that_can_start() {
        let mut state = State::default();
        state.running.push(job(1, 2.));
        let first = job(2, 3.);
        state.enqueue(&first);
        state.enqueue(&job(3, 1.));
        assert!(state.may_start(2, 5., || 1_000.));
        assert!(!state.may_start(2, 4.5, || 1_000.));
        assert!(!state.may_start(3, 5., || 1_000.));
        assert!(state.may_start(3, 6., || 1_000.));
        state.remove(&first);
        assert!(state.may_start(3, 5., || 1_000.));
    }

    #[test]
    fn a_smaller_job_can_pass_a_blocked_waiter_for_three_minutes() {
        let mut state = State::default();
        state.running.push(job(1, 2.));
        let large = job(2, 4.);
        state.enqueue(&large);
        state.enqueue(&job(3, 1.));
        assert!(state.may_start(3, 5., || 1_180.));
        assert!(!state.may_start(3, 5., || 1_181.));
        state.remove(&large);
        assert!(state.may_start(3, 5., || 1_181.));
    }

    #[test]
    fn a_remote_job_leaves_the_local_pool_idle() {
        let mut state = State::default();
        let mut remote = job(1, 0.);
        remote.location = Some("remote".into());
        state.running.push(remote);
        state.enqueue(&job(2, 6.));
        assert!(state.may_start(2, 5., || 1_000.));
    }

    #[test]
    fn grouped_job_count_and_manifest_stay_with_the_build() {
        let root = tempfile::tempdir().unwrap();
        let manifest = root.path().join("Cargo.toml");
        std::fs::write(&manifest, "[workspace]\n").unwrap();
        let path = manifest.display().to_string();
        let build = |options: Vec<String>| {
            let mut argv = vec!["cargo".to_owned(), "run".to_owned()];
            argv.extend(options);
            let job = crate::tools::describe(&argv, None, None).unwrap();
            (job.mem, job.key)
        };
        let expected = build(vec![
            "--release".into(),
            "--jobs=1".into(),
            "--manifest-path".into(),
            path.clone(),
        ]);
        assert_eq!(expected.0, 2.2);
        for args in [
            vec!["-qrj1".into(), "-m".into(), path.clone()],
            vec![format!("-qrm{path}"), "-j1".into()],
            vec![
                format!("-qrm={path}"),
                "-j1".into(),
                "arg".into(),
                "-j8".into(),
            ],
        ] {
            assert_eq!(build(args), expected);
        }
    }

    #[test]
    fn clean_reserves_the_whole_target_unless_a_profile_is_requested() {
        for (other, overlaps) in [
            ("clean", true),
            ("clean --release", true),
            ("clean --profile bench", true),
            ("test -r", true),
            ("build -qr", true),
            ("run placeholder -qr", false),
            ("r arg -rq", false),
            ("run --bin cli arg -qr", false),
            ("run --bin=cli arg -qr", false),
            ("run -qF feature arg -qr", false),
            ("run -qr arg", true),
            ("run --bin cli -qr arg", true),
            ("run -qF feature -r arg", true),
            ("--color never r -vvr arg", true),
            ("run -qr arg --profile dev --target-dir other", true),
            ("run arg --release", false),
            ("test filter -qr", true),
            ("build -rq", true),
            ("build -vvr", true),
            ("build -qrj2", true),
            ("clean -qr", true),
            ("build -qFr", false),
            ("build -prelease", false),
            ("build -Fr", false),
            ("build -qr --target-dir different", false),
            ("test -- -qr --release", false),
            ("test -- --profile release", false),
            ("clean --profile dev", false),
            ("build", false),
            ("clean --target-dir different", false),
        ] {
            let release = cargo("build --release", 1, None);
            let other = cargo(other, 2, None);
            for (first, second) in [(&release, &other), (&other, &release)] {
                for running in [false, true] {
                    let mut state = State::default();
                    if running {
                        state.running.push(first.clone());
                    } else {
                        state.enqueue(first);
                    }
                    state.enqueue(second);
                    assert_eq!(
                        state.same_lane(second),
                        overlaps,
                        "{:?}, {:?}",
                        first.key,
                        second.key
                    );
                    assert_eq!(state.may_start(second.pid, 16., now), !overlaps);
                }
            }
        }
    }

    #[test]
    fn grouped_release_clean_leaves_dev_jobs_alone() {
        let mut state = State::default();
        state.running.push(cargo("clean -qr", 1, None));
        let dev = cargo("build -qFr", 2, None);
        state.enqueue(&dev);
        assert!(state.may_start(2, 16., now));
    }

    #[test]
    fn blocked_clean_holds_its_place_across_profiles() {
        let mut state = State::default();
        state.running.push(cargo("build", 1, None));
        state.enqueue(&cargo("clean", 2, None));
        state.enqueue(&cargo("build --profile dist", 3, None));
        state.enqueue(&cargo("clean", 4, Some("manual")));
        assert!(!state.may_start(2, 16., now));
        assert!(!state.may_start(3, 16., now));
        assert!(state.may_start(4, 16., now));
        state.running.clear();
        assert!(state.may_start(2, 16., now));
        assert!(!state.may_start(3, 16., now));
    }
}

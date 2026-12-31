//! Execute a trusted batch using the same process reservations as single checks.
//! The coordinator never changes directory or runs a shell. Each worker repeats
//! approval and revision checks before it can commit a placement.
use crate::{
    config::{self, Checks},
    history::{self, Sample, Subscription},
    peer,
    plan::{Batch, LOCAL, Snapshot, Step},
    queue::{self, Job},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{BTreeMap as Map, BTreeSet as Set},
    env,
    io::{self, BufRead, BufReader, Read, Write},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

struct Selection {
    name: String,
    batch: Batch,
    checks: Checks,
    head: String,
    recipe: String,
    identity: String,
    local_only: bool,
}

pub fn policies() -> Result<Map<String, Batch>> {
    match config::private_bytes(&config::folder()?, "batches.json") {
        Ok(data) => Ok(serde_json::from_slice(&data)?),
        Err(e)
            if e.downcast_ref::<io::Error>()
                .is_some_and(|err| err.kind() == io::ErrorKind::NotFound) =>
        {
            Ok(Map::new())
        }
        Err(e) => Err(e.context("cannot read ~/.config/vapor-grid/batches.json")),
    }
}

// Concurrent sharing is optional. Do not hash, pass through, or record an
// arbitrary caller's environment when multiple terminals share one process.
fn shared_env() -> Map<String, String> {
    [
        "PATH",
        "HOME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "USERPROFILE",
        "SYSTEMROOT",
        "LOCALAPPDATA",
        "PATHEXT",
        "LANG",
        "LC_ALL",
        "VAPOR_GRID_STATE",
        "VAPOR_GRID_LOCAL",
        "VAPOR_GRID_POOL_GB",
        "VAPOR_GRID_LOAD",
        "VAPOR_GRID_SQUEEZE",
        "VAPOR_GRID_MAX_WAIT",
        "VAPOR_GRID_SSH_CONFIG",
    ]
    .into_iter()
    .filter_map(|key| env::var(key).ok().map(|v| (key.to_owned(), v)))
    .collect()
}

impl Selection {
    fn load(name: &str) -> Result<Self> {
        ensure!(config::name(name, 80), "choose a batch name");
        let batch = policies()?
            .remove(name)
            .context("choose a batch from ~/.config/vapor-grid/batches.json")?;
        batch.validate()?;
        let mut checks = config::checks()?;
        let mut root = None;
        let local_only = env::var("VAPOR_GRID_LOCAL").as_deref() == Ok("1");
        let mut approved = Map::new();
        for job in &batch.jobs {
            let c = checks
                .remove(&job.check)
                .with_context(|| format!("unknown check {}", job.check))?;
            ensure!(!c.accept, "an incoming approval cannot be a batch check");
            ensure!(
                !local_only || job.on.contains_key(LOCAL),
                "SSH disabled for {}",
                job.check
            );
            let cwd = c.path()?;
            ensure!(
                root.get_or_insert_with(|| cwd.clone()) == &cwd,
                "use the same Git root for all checks"
            );
            approved.insert(job.check.clone(), c);
        }
        let head = peer::revision_at(&root.context("empty batch")?)?;
        let recipe = config::digest(&(env!("CARGO_PKG_VERSION"), name, &batch, &approved));
        let identity = config::digest(&(&recipe, &head, local_only, batch.share.then(shared_env)));
        Ok(Self {
            name: name.into(),
            batch,
            checks: approved,
            head,
            recipe,
            identity,
            local_only,
        })
    }
    fn confirm(&self) -> Result<()> {
        ensure!(
            Self::load(&self.name)?.identity == self.identity,
            "batch inputs or approval changed"
        );
        Ok(())
    }

    fn sharing_key(&self) -> Result<String> {
        use sha2::{Digest, Sha256};
        let mut paths = Set::from([env::current_exe()?.canonicalize()?]);
        for check in self.checks.values() {
            let path = crate::executable_at(&check.command[0], &check.path()?)
                .context("concurrent sharing requires an identifiable executable")?;
            paths.insert(path.canonicalize()?);
        }
        let mut binaries = Vec::new();
        for path in paths {
            ensure!(path.is_file(), "expected a regular executable");
            let mut file = std::fs::File::open(&path)?;
            let mut digest = Sha256::new();
            io::copy(&mut file, &mut digest)?;
            binaries.push((
                path.to_str()
                    .context("use UTF-8 executable paths")?
                    .to_owned(),
                format!("{:x}", digest.finalize()),
            ));
        }
        Ok(config::digest(&(&self.identity, binaries)))
    }

    fn snapshot(&self) -> Result<Snapshot> {
        let mut state = Snapshot {
            estimates: history::estimates(&self.recipe)?,
            ..Default::default()
        };
        for j in &self.batch.jobs {
            let lane = self.checks[&j.check].lane.as_ref().unwrap_or(&j.check);
            state.lanes.insert(j.check.clone(), lane.clone());
        }
        Ok(state)
    }

    fn schedule(
        &self,
        state: &mut Snapshot,
        limits: &queue::Limits,
    ) -> Result<(Vec<Step>, Vec<serde_json::Value>)> {
        let root = self.checks[&self.batch.jobs[0].check].path()?;
        let mut view = queue::View::read(limits, &root)?;
        state.local = view.local_capacity();
        let mut blocked = Vec::new();
        let mut proposals = Map::new();
        for j in &self.batch.jobs {
            if state.running.contains_key(&j.check) || state.done.contains(&j.check) {
                continue;
            }
            let job = Job::named(&j.check, &self.checks[&j.check])?;
            for host in j.on.keys() {
                let key = (j.check.clone(), host.clone());
                let reason = if state.blocked.contains(&key) {
                    Some("retry delay")
                } else if host != LOCAL && (self.local_only || limits.wait.is_zero()) {
                    Some("SSH disabled")
                } else {
                    view.refusal(&job, host, limits)
                };
                if let Some(reason) = reason {
                    state.blocked.insert(key);
                    blocked
                        .push(serde_json::json!({"check":j.check,"target":host,"reason":reason}));
                }
            }
            state.local.requests.insert(j.check.clone(), job.mem);
            proposals.insert(j.check.as_str(), (job, &j.on));
        }
        // A pair can fit separately but fail together. Reserve the proposed
        // first wave in memory, then move any conflicts to another candidate.
        // Each retry removes at least one pair from this decision only.
        loop {
            view.reset();
            let steps = self.batch.plan(state)?;
            let mut changed = false;
            let mut wave: Vec<_> = steps.iter().take_while(|s| s.start_ms == 0).collect();
            // If outputs or earlier waiters rule out a combination, keep the
            // destination for the job with the fewest alternatives.
            wave.sort_by_cached_key(|s| {
                proposals[s.check.as_str()]
                    .1
                    .keys()
                    .filter(|host| !state.blocked.contains(&(s.check.clone(), (*host).clone())))
                    .count()
            });
            for step in wave {
                let job = &proposals[step.check.as_str()].0;
                if let Some(reason) = view.refusal(job, &step.target, limits) {
                    state
                        .blocked
                        .insert((step.check.clone(), step.target.clone()));
                    blocked.push(serde_json::json!({"check":step.check,"target":step.target,"reason":reason}));
                    changed = true;
                } else {
                    view.reserve(job, &step.target);
                }
            }
            if !changed {
                return Ok((steps, blocked));
            }
        }
    }

    fn process(&self, step: &Step, wait: Duration, immediate: bool) -> Result<Command> {
        let mut cmd = Command::new(env::current_exe()?);
        if self.batch.share {
            cmd.env_clear().envs(shared_env());
        }
        let deadline = if immediate {
            0
        } else {
            history::millis().saturating_add(wait.as_millis().min(25_000) as u64)
        };
        cmd.args([
            "_unit",
            &self.name,
            &step.check,
            &step.target,
            &self.identity,
            &deadline.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped());
        Ok(cmd)
    }
}

fn announce(status: &str) -> Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{status}")?;
    out.flush()?;
    Ok(())
}

fn enabled() -> Result<()> {
    ensure!(
        env::var("VAPOR_GRID").as_deref() != Ok("0") && env::var_os("VAPOR_GRID_HELD").is_none(),
        "a batch needs an active queue outside another reservation"
    );
    Ok(())
}

// Only the explicit pre-launch header means the coordinator can try again.
// Once a worker announces a start, even exit 75 is a result.
pub fn unit(args: &[String]) -> Result<i32> {
    enabled()?;
    let [name, id, host, identity, budget] = args else {
        bail!("invalid unit")
    };
    let until = budget.parse::<u64>()?;
    let deadline =
        Instant::now() + Duration::from_millis(until.saturating_sub(history::millis()).min(25_000));
    let allowed = || (until == 0 && host == LOCAL) || Instant::now() < deadline;
    if !allowed() {
        announce("deferred")?;
        return Ok(75);
    }
    let set = Selection::load(name)?;
    let job = set
        .batch
        .jobs
        .iter()
        .find(|j| &j.check == id)
        .context("unknown unit")?;
    ensure!(
        set.identity == *identity && job.on.contains_key(host),
        "selection changed"
    );
    let check = &set.checks[id];
    let reservation = Job::named(id, check)?;
    env::set_current_dir(check.path()?)?;
    if host == LOCAL {
        if allowed() && queue::admit(&reservation)? == queue::Admission::Granted {
            set.confirm()?;
            if allowed() {
                announce("started")?;
                return crate::launch(&check.command, true, true);
            }
        }
    } else {
        ensure!(!set.local_only, "SSH is disabled");
        if queue::try_remote(&reservation, host, deadline)? {
            match peer::attempt(id, check, host, Some(&set.head), deadline, || {
                set.confirm()?;
                ensure!(Instant::now() < deadline, "placement deadline expired");
                announce("started")?;
                Ok(true)
            }) {
                Ok(code) => return Ok(code),
                Err(e) => {
                    eprintln!("vapor-grid: {host} declined {id} before launch ({e:#})");
                    if e.is::<peer::Paused>() {
                        announce("paused")?;
                        return Ok(75);
                    }
                }
            }
        }
    }
    announce("deferred")?;
    Ok(75)
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Passed,
    Failed(i32),
    Refused,
    Paused,
    Unknown,
}

impl Outcome {
    fn as_record(&self) -> (&'static str, i32) {
        match *self {
            Self::Passed => ("passed", 0),
            Self::Failed(code) => ("failed", code),
            Self::Refused => ("refused", 75),
            Self::Paused => ("paused", 75),
            Self::Unknown => ("unknown", 255),
        }
    }
}

// Commands which supply individual case evidence can use any test runner.
// Never buffer unbounded test output or the rest of a long line.
pub(crate) fn stream(source: impl Read, output: &mut impl Write, cases: &[String]) -> Result<bool> {
    let mut input = BufReader::new(source);
    if cases.is_empty() {
        io::copy(&mut input, output)?;
        return Ok(true);
    }
    let mut expected: Set<_> = cases.iter().map(String::as_str).collect();
    let mut ok = true;
    let mut at_start = true;
    let mut part = Vec::with_capacity(256);
    loop {
        part.clear();
        if (&mut input).take(256).read_until(b'\n', &mut part)? == 0 {
            break;
        }
        output.write_all(&part)?;
        let complete = part.ends_with(b"\n");
        if at_start && part.starts_with(b"grid-case ") {
            let passed = std::str::from_utf8(&part)
                .ok()
                .and_then(|s| {
                    s.trim_end_matches(['\r', '\n'])
                        .strip_prefix("grid-case ok ")
                })
                .is_some_and(|id| expected.remove(id));
            ok &= complete && passed;
        }
        at_start = complete;
    }
    Ok(ok && expected.is_empty())
}

fn execute(mut cmd: Command, cases: &[String]) -> Result<Outcome> {
    let mut child = cmd.spawn().context("cannot start Grid worker")?;
    let output = child.stdout.take().unwrap();
    let mut reader = BufReader::new(output);
    let mut first = String::new();
    let protocol = (&mut reader).take(32).read_line(&mut first);
    let covered = match protocol {
        Ok(_) if first == "started\n" => stream(&mut reader, &mut io::stdout(), cases),
        _ => Ok(false),
    };
    drop(reader);
    let code = child.wait()?.code();
    if first == "deferred\n" && code == Some(75) {
        return Ok(Outcome::Refused);
    }
    if first == "paused\n" && code == Some(75) {
        return Ok(Outcome::Paused);
    }
    if first != "started\n" || code.is_none() || code == Some(255) || covered.is_err() {
        return Ok(Outcome::Unknown);
    }
    if code != Some(0) {
        return Ok(Outcome::Failed(code.unwrap()));
    }
    if !covered? {
        eprintln!("vapor-grid: expected each listed case to pass once");
        return Ok(Outcome::Failed(1));
    }
    Ok(Outcome::Passed)
}

struct Finished {
    step: Step,
    started: Instant,
    outcome: Outcome,
}

fn elapsed(since: Instant) -> u64 {
    since.elapsed().as_millis() as u64
}

pub fn run(name: &str, preview: bool) -> Result<i32> {
    let mut set = Selection::load(name)?;
    let limits = queue::settings()?;
    for (h, slots) in &mut set.batch.slots {
        if h != LOCAL {
            *slots = (*slots).min(limits.slots(h));
        }
    }
    let mut state = set.snapshot()?;
    if preview {
        let (steps, blocked) = set.schedule(&mut state, &limits)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "batch":name, "revision":set.head,"steps":steps,"blocked":blocked,
                "complete":steps.len()==set.batch.jobs.len(),
                "actions":set.batch.actions.as_ref().filter(|_|!set.local_only && !limits.wait.is_zero()),
            }))?
        );
        return Ok(0);
    }
    enabled()?;
    let id = history::attempt();
    if !set.batch.share {
        return distribute(&set, state, &id, &limits);
    }
    let key = set.sharing_key()?;
    let role = history::claim(&key, &id)?;
    let result = (|| {
        let code = match &role {
            Subscription::Joining(owner) => history::join(owner, limits.wait)?,
            Subscription::Leader => distribute(&set, state, &id, &limits)?,
        };
        if code == 0 {
            set.confirm()?;
            ensure!(
                set.sharing_key()? == key,
                "a shared executable changed during the batch"
            );
        }
        Ok(code)
    })();
    if matches!(role, Subscription::Leader) {
        history::complete(&id, *result.as_ref().unwrap_or(&255))?;
    }
    result
}

fn distribute(
    set: &Selection,
    mut state: Snapshot,
    attempt: &str,
    limits: &queue::Limits,
) -> Result<i32> {
    let Some(policy) = set
        .batch
        .actions
        .as_ref()
        .filter(|_| !set.local_only && !limits.wait.is_zero())
    else {
        return coordinate(set, state, attempt, limits);
    };
    let root = set.checks[&set.batch.jobs[0].check].path()?;
    let Some(watch) = policy.active(&root, &set.head)? else {
        return coordinate(set, state, attempt, limits);
    };
    // Only isolated vertices can be covered by CI. No dependents can see
    // these as passed or expect local artifacts while the observer is active.
    state.done.extend(policy.checks.keys().cloned());
    let local = coordinate(set, state, attempt, limits)?;
    if local != 0 {
        return Ok(local);
    }
    let ids = [watch.run, watch.attempt];
    let (code, observed) = watch.finish(&root, &set.head)?;
    set.confirm()?;
    let outcome = match code {
        0 => "passed",
        75 => "pending",
        255 => "unknown",
        _ => "failed",
    };
    for check in policy.checks.keys() {
        let sample = Sample {
            batch: set.name.clone(),
            attempt: attempt.into(),
            revision: set.head.clone(),
            check: check.clone(),
            target: "github-actions".into(),
            timestamp_ms: history::millis(),
            wait_ms: 0,
            elapsed_ms: observed,
            outcome: outcome.into(),
            code,
            recipe: set.recipe.clone(),
            actions: Some(ids),
        };
        if let Err(error) = sample.record() {
            eprintln!("vapor-grid: could not record timing ({error:#})");
        }
    }
    Ok(code)
}

fn coordinate(
    set: &Selection,
    mut state: Snapshot,
    attempt: &str,
    limits: &queue::Limits,
) -> Result<i32> {
    let wait = limits.wait;
    let jobs: Map<_, _> = set
        .batch
        .jobs
        .iter()
        .map(|j| (j.check.clone(), j))
        .collect();
    let (tx, rx) = mpsc::channel::<Finished>();
    let mut in_flight: Map<String, (Instant, u64)> = Map::new();
    let mut ready = Map::new();
    let mut retry: Map<(String, String), Instant> = Map::new();
    let mut last_blocked = Vec::new();
    let mut result = 0;
    while state.done.len() != jobs.len() {
        let now = Instant::now();
        retry.retain(|_, at| *at > now);
        state.blocked = retry.keys().cloned().collect();
        for (id, j) in &jobs {
            if !state.done.contains(id)
                && !in_flight.contains_key(id)
                && j.needs.iter().all(|dep| state.done.contains(dep))
            {
                let since = ready.entry(id.clone()).or_insert(now);
                if now.saturating_duration_since(*since) > wait && result == 0 {
                    result = 75;
                    eprintln!("vapor-grid: {id} did not start before the wait limit");
                }
            }
        }
        for (id, (since, estimate)) in &in_flight {
            state.running.get_mut(id).unwrap().1 = estimate.saturating_sub(elapsed(*since)).max(1);
        }
        if result == 0 {
            let (schedule, blocked) = set.schedule(&mut state, limits)?;
            if in_flight.is_empty() && schedule.is_empty() && blocked != last_blocked {
                if let Some(first) = blocked.first() {
                    eprintln!("vapor-grid: waiting for capacity ({first})");
                }
                last_blocked = blocked;
            }
            for step in schedule.into_iter().take_while(|s| s.start_ms == 0) {
                let check = step.check.clone();
                let duration = step.duration();
                let budget = wait.saturating_sub(ready[&check].elapsed());
                let cmd = set.process(&step, budget, wait.is_zero())?;
                let cases = jobs[&check].cases.clone();
                let started = Instant::now();
                state
                    .running
                    .insert(check.clone(), (step.target.clone(), duration));
                in_flight.insert(check.clone(), (started, duration));
                let sender = tx.clone();
                thread::spawn(move || {
                    let outcome = execute(cmd, &cases).unwrap_or_else(|err| {
                        eprintln!("vapor-grid: {} failed ({err:#})", step.check);
                        Outcome::Unknown
                    });
                    let _ = sender.send(Finished {
                        step,
                        started,
                        outcome,
                    });
                });
            }
        }
        if in_flight.is_empty() && result != 0 {
            break;
        }
        let time_left = ready
            .iter()
            .filter(|(id, _)| !state.done.contains(*id) && !in_flight.contains_key(*id))
            .map(|(_, at)| wait.saturating_sub(at.elapsed()))
            .min()
            .unwrap_or(Duration::from_secs(1));
        let delay = retry
            .values()
            .map(|at| at.saturating_duration_since(Instant::now()))
            .min()
            .unwrap_or(Duration::from_secs(1))
            .min(Duration::from_secs(1));
        let delay = if result == 0 {
            delay.min(time_left)
        } else {
            delay
        };
        let Ok(Finished {
            step,
            started,
            mut outcome,
        }) = rx.recv_timeout(delay)
        else {
            continue;
        };
        state.running.remove(&step.check);
        in_flight.remove(&step.check);
        let duration = elapsed(started);
        if outcome == Outcome::Passed
            && let Err(e) = set.confirm()
        {
            eprintln!("vapor-grid: {e:#}");
            outcome = Outcome::Failed(1);
        }
        let (label, code) = outcome.as_record();
        let before = started
            .saturating_duration_since(ready[&step.check])
            .as_millis() as u64;
        let sample = Sample {
            batch: set.name.clone(),
            attempt: attempt.into(),
            revision: set.head.clone(),
            check: step.check.clone(),
            target: step.target.clone(),
            timestamp_ms: history::millis(),
            wait_ms: before,
            elapsed_ms: duration,
            outcome: label.into(),
            code,
            recipe: set.recipe.clone(),
            actions: None,
        };
        if let Err(error) = sample.record() {
            eprintln!("vapor-grid: could not record timing ({error:#})");
        }
        eprintln!(
            "vapor-grid: {} on {} {label} in {duration} ms",
            step.check, step.target
        );
        match outcome {
            Outcome::Passed => {
                state.done.insert(step.check);
            }
            Outcome::Paused => {
                // Host pressure applies to every check on this alias. Lane,
                // input and per-volume refusals affect only the attempted pair.
                let until = Instant::now() + Duration::from_secs(10);
                for job in jobs.values().filter(|j| j.on.contains_key(&step.target)) {
                    retry.insert((job.check.clone(), step.target.clone()), until);
                }
            }
            Outcome::Refused => {
                let backoff = if step.target == LOCAL { 1 } else { 10 };
                retry.insert(
                    (step.check, step.target),
                    Instant::now() + Duration::from_secs(backoff),
                );
            }
            Outcome::Failed(_) => {
                if result != 255 {
                    result = 1;
                }
            }
            Outcome::Unknown => {
                result = 255;
            }
        }
    }
    if result == 255 {
        eprintln!(
            "vapor-grid: batch {attempt} has an unknown outcome. Check the original run before retrying."
        );
    }
    Ok(result)
}

#[test]
fn output_is_streamed_and_coverage_is_exact() {
    let cases = ["a".to_owned()];
    for (input, valid) in [
        ("grid-case ok a\n", true),
        ("grid-case ok a\r\n", true),
        ("grid-case ok a", false),
        ("grid-case ok b\n", false),
        ("grid-case skip a\n", false),
        ("grid-case ok a\ngrid-case ok a\n", false),
        ("", false),
    ] {
        let mut out = Vec::new();
        assert_eq!(stream(input.as_bytes(), &mut out, &cases).unwrap(), valid);
        assert_eq!(out, input.as_bytes());
    }
    let data = "a".repeat(256) + "grid-case ok a\n";
    assert!(!stream(data.as_bytes(), &mut io::sink(), &cases).unwrap());
}

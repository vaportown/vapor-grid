//! Execute a trusted batch using the same process reservations as single checks.
//! The coordinator never changes directory or runs a shell. Each worker repeats
//! approval and revision checks before it can commit a placement.
use crate::{
    actions,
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
    process::{Child, Command, Stdio},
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

    fn snapshot(&self, wait: Duration) -> Result<Snapshot> {
        let timings = history::estimates(&self.recipe)?;
        let mut state = Snapshot {
            estimates: timings.checks,
            workflows: timings.workflows,
            ..Default::default()
        };
        for j in &self.batch.jobs {
            let lane = self.checks[&j.check].lane.as_ref().unwrap_or(&j.check);
            state.lanes.insert(j.check.clone(), lane.clone());
            state.budgets.insert(j.check.clone(), wait);
        }
        Ok(state)
    }

    fn schedule(
        &self,
        attempt: Option<&str>,
        state: &mut Snapshot,
        limits: &queue::Limits,
    ) -> Result<(Vec<Step>, Vec<serde_json::Value>)> {
        let root = self.checks[&self.batch.jobs[0].check].path()?;
        let mut view = queue::View::read(limits, &root)?;
        self.place(state, limits, &mut view, attempt)
    }

    fn place(
        &self,
        state: &mut Snapshot,
        limits: &queue::Limits,
        view: &mut queue::View,
        attempt: Option<&str>,
    ) -> Result<(Vec<Step>, Vec<serde_json::Value>)> {
        view.reset();
        let active = attempt.map(|id| view.project(id)).unwrap_or_default();
        state.local = view.local_capacity();
        if attempt.is_some() {
            for (id, (target, remaining)) in &state.running {
                if target == LOCAL {
                    state
                        .local
                        .active
                        .push((Snapshot::release(*remaining), self.checks[id].mem));
                }
            }
        }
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
        // The first wave must fit before any predicted release. Workers
        // independently enforce the full queue rules under the lock.
        view.restore(active);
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

    fn forecast(
        &self,
        state: &Snapshot,
        limits: &queue::Limits,
        observation: actions::Observation,
    ) -> Result<Forecast> {
        // Both alternatives, including the displayed steps and refusals, use
        // the same capacity reading. Planning does not reserve resources.
        let root = self.checks[&self.batch.jobs[0].check].path()?;
        let mut view = queue::View::read(limits, &root)?;
        let (steps, blocked) = self.place(&mut state.clone(), limits, &mut view, None)?;
        let mut result = Forecast {
            steps,
            blocked,
            comparison: None,
        };
        let Some(policy) = self
            .batch
            .actions
            .as_ref()
            .filter(|_| !self.local_only && !limits.wait.is_zero())
        else {
            return Ok(result);
        };
        let Some(workflow_ms) = policy
            .workflow_ms
            .as_ref()
            .and_then(|hint| hint.forecast(&state.workflows, observation.age_ms))
        else {
            return Ok(result);
        };
        let mut covered = state.clone();
        covered.done.extend(policy.checks.keys().cloned());
        let (siblings, _) = self.place(&mut covered, limits, &mut view, None)?;
        result.comparison = Some(Comparison::new(
            workflow_ms,
            observation,
            limits.wait,
            self.batch.jobs.len(),
            policy.checks.len(),
            &result.steps,
            &siblings,
        ));
        Ok(result)
    }

    fn process(
        &self,
        step: &Step,
        attempt: &str,
        wait: Duration,
        immediate: bool,
    ) -> Result<Command> {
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
            attempt,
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
    let [name, id, host, identity, attempt, budget] = args else {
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
    ensure!(config::name(attempt, 80), "invalid batch attempt");
    let mut reservation = Job::named(id, check)?;
    reservation.attempt = Some(attempt.clone());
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

fn observe(mut child: Child, cases: &[String]) -> Result<Outcome> {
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

struct Forecast {
    steps: Vec<Step>,
    blocked: Vec<serde_json::Value>,
    comparison: Option<Comparison>,
}

/// Compare time to *all* results, including the unmapped sibling checks.
/// Missing end times mean the current queue cannot place every check.
#[derive(serde::Serialize)]
struct Comparison {
    workflow_ms: u64,
    age_ms: u64,
    poll_ms: u64,
    remaining_ms: u64,
    direct_ms: Option<u64>,
    with_actions_ms: Option<u64>,
    join: bool,
}

impl Comparison {
    fn new(
        workflow_ms: u64,
        observation: actions::Observation,
        wait: Duration,
        count: usize,
        mapped: usize,
        direct: &[Step],
        siblings: &[Step],
    ) -> Self {
        let budget = wait.min(actions::MAX_WAIT).as_millis() as u64;
        let age_ms = observation.age_ms;
        let poll_ms = observation.interval.as_millis() as u64;
        // A run past its estimate has no known finish. Fall back to the full
        // estimate instead of predicting that a stalled run will finish now.
        let estimate = if age_ms < workflow_ms {
            workflow_ms - age_ms
        } else {
            workflow_ms
        };
        // Account for the next observation, including a final poll at deadline.
        let remaining_ms = if estimate > budget {
            estimate
        } else {
            (estimate.div_ceil(poll_ms) * poll_ms).min(budget)
        };
        let finish = |steps: &[Step]| steps.iter().map(|s| s.finish_ms).max().unwrap_or(0);
        let direct_ms = (direct.len() == count).then(|| finish(direct));
        let with_actions_ms =
            (siblings.len() + mapped == count).then(|| remaining_ms.max(finish(siblings)));
        let join = remaining_ms <= budget
            && match (direct_ms, with_actions_ms) {
                (Some(a), Some(b)) => b <= a,
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (None, None) => {
                    siblings.len() + mapped > direct.len()
                        || (siblings.len() + mapped == direct.len()
                            && remaining_ms.max(finish(siblings)) <= finish(direct))
                }
            };
        Self {
            workflow_ms,
            age_ms,
            poll_ms,
            remaining_ms,
            direct_ms,
            with_actions_ms,
            join,
        }
    }
}

struct Finished {
    step: Step,
    started: Instant,
    outcome: Outcome,
}

// Prepare the reader before a command can start. If the OS refuses a
// thread, the coordinator can stop placing and drain the earlier workers.
fn reader(
    sender: mpsc::Sender<Finished>,
    step: Step,
    started: Instant,
    cases: Vec<String>,
) -> io::Result<mpsc::SyncSender<Result<Child>>> {
    let (launch, request) = mpsc::sync_channel::<Result<Child>>(1);
    thread::Builder::new().spawn(move || {
        let Ok(child) = request.recv() else {
            return;
        };
        let outcome = child
            .and_then(|child| observe(child, &cases))
            .unwrap_or_else(|err| {
                eprintln!("vapor-grid: {} failed ({err:#})", step.check);
                Outcome::Unknown
            });
        let _ = sender.send(Finished {
            step,
            started,
            outcome,
        });
    })?;
    Ok(launch)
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
    let state = set.snapshot(limits.wait)?;
    if preview {
        let Forecast {
            steps,
            blocked,
            comparison,
        } = set.forecast(
            &state,
            &limits,
            actions::Observation {
                age_ms: 0,
                interval: actions::POLL,
            },
        )?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "batch":name, "revision":set.head,"steps":steps,"blocked":blocked,
                "complete":steps.len()==set.batch.jobs.len(),
                "comparison":comparison,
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
    let prefer = |observation| {
        if policy.workflow_ms.is_none() {
            return Ok(true);
        }
        let Some(cost) = set.forecast(&state, limits, observation)?.comparison else {
            return Ok(true);
        };
        eprintln!("vapor-grid: {}", serde_json::to_string(&cost)?);
        Ok(cost.join)
    };
    let Some(watch) = policy.active(&root, &set.head, prefer)? else {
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
    let (code, observed, workflow_ms) = watch.finish(&root, &set.head)?;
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
            workflow_ms,
        };
        if let Err(error) = sample.record() {
            eprintln!("vapor-grid: could not record timing ({error:#})");
        }
    }
    Ok(code)
}

// A timeout must leave time for reconsidering a predicted release. Use the
// original launch instant so planning time cannot postpone an overrun.
fn next_wake(
    decision: Instant,
    now: Instant,
    running: &Map<String, (Instant, u64)>,
    delay: Duration,
) -> Duration {
    running
        .values()
        .map(|(since, ms)| *since + Duration::from_millis(*ms))
        .filter(|at| *at > decision)
        .map(|at| at.saturating_duration_since(now))
        .fold(delay, Duration::min)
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
    let remaining_budget = |ready: &Map<String, Instant>, state: &Snapshot| {
        ready
            .iter()
            .filter(|(id, _)| !state.done.contains(*id) && !state.running.contains_key(*id))
            .map(|(_, at)| wait.saturating_sub(at.elapsed()))
            .min()
    };
    while state.done.len() != jobs.len() {
        let now = Instant::now();
        retry.retain(|_, at| *at > now);
        state.blocked = retry.keys().cloned().collect();
        // Children keep their full budget until all prerequisites finish.
        for (id, j) in &jobs {
            if !state.done.contains(id)
                && !in_flight.contains_key(id)
                && j.needs.iter().all(|dep| state.done.contains(dep))
            {
                let since = ready.entry(id.clone()).or_insert(now);
                let age = now.saturating_duration_since(*since);
                state.budgets.insert(id.clone(), wait.saturating_sub(age));
                if age > wait && result == 0 {
                    result = 75;
                    eprintln!("vapor-grid: {id} did not start before the wait limit");
                }
            }
        }
        for (id, (since, estimate)) in &in_flight {
            let age = now.saturating_duration_since(*since).as_millis() as u64;
            state.running.get_mut(id).unwrap().1 = estimate.saturating_sub(age);
        }
        if result == 0 {
            // An overdue reservation stays occupied. Other jobs in this
            // batch can still have useful release estimates.
            let active = (!state.running.is_empty()).then_some(attempt);
            let (schedule, blocked) = set.schedule(active, &mut state, limits)?;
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
                let mut cmd = set.process(&step, attempt, budget, wait.is_zero())?;
                let cases = jobs[&check].cases.clone();
                let started = Instant::now();
                let target = step.target.clone();
                let launch = match reader(tx.clone(), step, started, cases) {
                    Ok(launch) => launch,
                    Err(e) => {
                        eprintln!("vapor-grid: cannot start the reader for {check} ({e})");
                        result = 1;
                        break;
                    }
                };
                // On systems without pipe2, a concurrent spawn can inherit
                // another worker's pipe before close-on-exec is set. Create
                // each child here so siblings cannot delay its EOF.
                let child = cmd.spawn().context("cannot start Grid worker");
                if launch.send(child).is_err() {
                    eprintln!("vapor-grid: lost the reader for {check}");
                    result = 255;
                    break;
                }
                state.running.insert(check.clone(), (target, duration));
                in_flight.insert(check, (started, duration));
            }
        }
        if in_flight.is_empty() && result != 0 {
            break;
        }
        let time_left = remaining_budget(&ready, &state);
        let delay = retry
            .values()
            .map(|at| at.saturating_duration_since(Instant::now()))
            .min()
            .unwrap_or(Duration::from_secs(1))
            .min(Duration::from_secs(1));
        let delay = match time_left {
            Some(left) if result == 0 => {
                next_wake(now, Instant::now(), &in_flight, delay.min(left))
            }
            _ => delay,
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
            workflow_ms: None,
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
fn cancelled_launch_releases_the_reader_and_a_failed_spawn_reports_once() {
    let prepare = || {
        let (tx, rx) = mpsc::channel();
        let step = Step {
            check: "sample".into(),
            target: LOCAL.into(),
            start_ms: 0,
            finish_ms: 1,
        };
        let launch = reader(tx, step, Instant::now(), Vec::new()).unwrap();
        (launch, rx)
    };
    let (launch, result) = prepare();
    drop(launch);
    let disconnected = |rx: &mpsc::Receiver<Finished>| {
        matches!(
            rx.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        )
    };
    assert!(disconnected(&result));

    let (launch, result) = prepare();
    launch.send(Err(anyhow::anyhow!("no worker"))).unwrap();
    let report = result.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(report.step.check, "sample");
    assert_eq!(report.outcome, Outcome::Unknown);
    assert!(disconnected(&result));
}

#[test]
fn reconsider_a_release_before_a_waiter_runs_out_of_time() {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let jobs = Map::from([
        ("early".into(), (start, 550)),
        ("late".into(), (at(100), 1500)),
    ]);
    let wake = |decision, now, budget| {
        next_wake(at(decision), at(now), &jobs, Duration::from_millis(budget)).as_millis()
    };
    assert_eq!(wake(120, 150, 920), 400);
    assert_eq!(wake(120, 560, 920), 0);
    assert_eq!(wake(550, 560, 350), 350);
    assert_eq!(wake(1000, 1010, 940), 590);
    assert_eq!(wake(1600, 1700, 240), 240);
}

#[test]
fn compare_a_full_batch_with_live_ci() {
    let steps = |times: &[u64]| {
        times
            .iter()
            .map(|end| Step {
                check: "test".into(),
                target: "local".into(),
                start_ms: 0,
                finish_ms: *end,
            })
            .collect::<Vec<_>>()
    };
    let choose = |elapsed, timeout, direct: &[u64], siblings: &[u64]| {
        Comparison::new(
            240_000,
            actions::Observation {
                age_ms: elapsed,
                interval: actions::POLL,
            },
            Duration::from_secs(timeout),
            2,
            1,
            &steps(direct),
            &steps(siblings),
        )
    };
    assert!(!choose(0, 900, &[1980, 4000], &[1980]).join);
    assert!(choose(220_000, 900, &[20_000, 18_000], &[18_000]).join);
    assert!(choose(0, 900, &[1_000, 350_000], &[350_000]).join);
    assert!(!choose(0, 900, &[100_000, 250_000], &[300_000]).join);
    assert!(choose(0, 900, &[10], &[10]).join);
    assert!(!choose(0, 150, &[10], &[10]).join);
    assert!(!choose(0, 900, &[500_000, 550_000], &[]).join);
    assert!(!choose(250_000, 900, &[25_000, 30_000], &[25_000]).join);
    assert_eq!(choose(235_000, 8, &[10], &[]).remaining_ms, 8000);
    assert_eq!(choose(225_000, 60, &[], &[]).remaining_ms, 20_000);
    assert!(
        !Comparison::new(
            910_000,
            actions::Observation {
                age_ms: 0,
                interval: actions::POLL
            },
            Duration::from_secs(3600),
            1,
            1,
            &[],
            &[]
        )
        .join
    );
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

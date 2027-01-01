//! Observe one GitHub Actions push attempt without scheduling work.
mod pacing;

use crate::{config, history, peer, queue};
use anyhow::{Context, Result, anyhow, bail, ensure};
use pacing::Allowance;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const JOB_LIMIT: usize = 500;
const PAGE: usize = 100;
pub const MAX_WAIT: Duration = Duration::from_secs(900);
pub const POLL: Duration = Duration::from_secs(10);

struct Request<'a> {
    repo: &'a str,
    workflow: &'a str,
    run: u64,
    attempt: u64,
    jobs: BTreeSet<&'a str>,
}

fn number(s: &str) -> Result<u64> {
    ensure!(
        s.bytes().all(|b| b.is_ascii_digit()) && !s.starts_with('0'),
        "use a positive run ID and attempt number"
    );
    s.parse().context("invalid run ID or attempt")
}

fn job_name(s: &str) -> bool {
    (1..=256).contains(&s.len()) && s.trim() == s && !s.chars().any(char::is_control)
}

fn request(args: &[String]) -> Result<Request<'_>> {
    let [repo, workflow, id, attempt, names @ ..] = args else {
        bail!("use vapor-grid actions OWNER/REPO WORKFLOW.yml RUN_ID ATTEMPT [JOB ...]")
    };
    let (owner, project) = repo.split_once('/').context("use OWNER/REPO")?;
    ensure!(
        config::name(owner, 39)
            && config::name(project, 100)
            && !repo.contains("..")
            && !project.ends_with(".git")
            && config::name(workflow, 255)
            && !workflow.contains("..")
            && (workflow.ends_with(".yml") || workflow.ends_with(".yaml")),
        "use OWNER/REPO and the workflow file name"
    );
    let jobs: BTreeSet<_> = names.iter().map(String::as_str).collect();
    ensure!(
        jobs.len() == names.len() && jobs.len() <= JOB_LIMIT && jobs.iter().all(|s| job_name(s)),
        "use distinct job names of up to 256 bytes"
    );
    Ok(Request {
        repo,
        workflow,
        run: number(id)?,
        attempt: number(attempt)?,
        jobs,
    })
}

// Bound the response as well as the process. A CLI can close stdout and then hang.
fn output(cmd: &mut Command, limit: u64) -> Result<(ExitStatus, Vec<u8>)> {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut child = peer::Transport(
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let stdout = child
        .0
        .stdout
        .take()
        .context("cannot read command output")?;
    let bytes = peer::bounded(deadline, move || {
        let mut bytes = Vec::new();
        stdout.take(limit + 1).read_to_end(&mut bytes)?;
        Ok(bytes)
    })?;
    ensure!(
        bytes.len() as u64 <= limit,
        "response exceeds the size limit"
    );
    while child.0.try_wait()?.is_none() {
        ensure!(Instant::now() < deadline, "command timed out");
        thread::sleep(Duration::from_millis(5));
    }
    Ok((child.0.wait()?, bytes))
}

fn origin_matches(url: &str, expected: &str) -> bool {
    [
        "https://github.com/",
        "git@github.com:",
        "ssh://git@github.com/",
    ]
    .into_iter()
    .any(|prefix| {
        url.strip_prefix(prefix).is_some_and(|repo| {
            repo.strip_suffix(".git")
                .unwrap_or(repo)
                .eq_ignore_ascii_case(expected)
        })
    })
}

fn checkout(root: &Path, repo: &str) -> Result<String> {
    let head = peer::revision_at(root)?;
    // Verify both the checkout's URL and what Git would use after URL rewrites.
    for args in [
        ["config", "--local", "--get-all", "remote.origin.url"],
        ["remote", "get-url", "--all", "origin"],
    ] {
        let (status, raw) = output(
            Command::new("git")
                .current_dir(root)
                .args([
                    "--no-pager",
                    "--no-optional-locks",
                    "-c",
                    "core.fsmonitor=false",
                ])
                .args(args),
            1024,
        )
        .context("cannot verify the Git origin")?;
        ensure!(status.success(), "cannot verify the Git origin");
        let line = std::str::from_utf8(&raw)?
            .strip_suffix('\n')
            .context("invalid Git origin")?;
        let url = line.strip_suffix('\r').unwrap_or(line);
        ensure!(
            origin_matches(url, repo),
            "use a checkout whose origin matches the GitHub.com repository"
        );
    }
    Ok(head)
}

struct Github(PathBuf);

impl Github {
    fn find(root: &Path) -> Result<Option<Self>> {
        let root = root.canonicalize()?;
        let path = env::var_os("PATH").context("set PATH to include gh")?;
        for dir in env::split_paths(&path).filter(|d| d.is_absolute()) {
            let exe = dir.join(if cfg!(windows) { "gh.exe" } else { "gh" });
            if exe.is_file() {
                let resolved = exe.canonicalize()?;
                ensure!(!resolved.starts_with(&root), "use gh outside the checkout");
                return Ok(Some(Self(resolved)));
            }
        }
        Ok(None)
    }

    fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.read(path, false)?
            .map(|(body, _)| body)
            .context("cannot read GitHub Actions. Check gh auth status and repository access")
    }

    fn read<T: DeserializeOwned>(
        &self,
        path: &str,
        metered: bool,
    ) -> Result<Option<(T, Allowance)>> {
        // All URL components come from validated arguments. Ignore links in the
        // response and keep the CLI's authentication and diagnostics private.
        let mut gh = Command::new(&self.0);
        for key in [
            "GH_HOST",
            "GH_REPO",
            "GH_PATH",
            "GH_EXTENSION",
            "GH_EXTENSION_DIR",
            "GH_CONFIG_DIR",
            "GH_DEBUG",
            "GH_FORCE_TTY",
            "GH_REFRESH_LOG_PATH",
            "GH_HTTP_UNIX_SOCKET",
            "GITHUB_API_URL",
            "GITHUB_SERVER_URL",
        ] {
            gh.env_remove(key);
        }
        gh.env("GH_PROMPT_DISABLED", "1")
            .env("GH_TELEMETRY", "0")
            .env("GH_NO_UPDATE_NOTIFIER", "1")
            .env("GH_NO_EXTENSION_UPDATE_NOTIFIER", "1")
            .env("GH_PAGER", "")
            .args(["api", "--hostname", "github.com", "--method", "GET"]);
        if metered {
            gh.arg("--include");
        }
        gh.arg(path);
        const BODY: usize = 4 * 1024 * 1024;
        let limit = if metered {
            BODY + pacing::HEADER_LIMIT
        } else {
            BODY
        };
        let (status, bytes) = output(&mut gh, limit as u64)
            .context("cannot read GitHub Actions. Check gh auth status and repository access")?;
        // Only discovery can fall back to the approved checks on gh failure
        // (1) or missing authentication (4). Cancellation and bad data fail.
        match status.code() {
            Some(0) => {
                let (body, allowance) = if metered {
                    Allowance::response(&bytes)?
                } else {
                    (bytes.as_slice(), Allowance::default())
                };
                ensure!(body.len() <= BODY, "response exceeds the size limit");
                let value =
                    serde_json::from_slice(body).map_err(|_| anyhow!("invalid GitHub response"))?;
                Ok(Some((value, allowance)))
            }
            Some(1 | 4) => Ok(None),
            _ => bail!("GitHub CLI interrupted"),
        }
    }
}

#[derive(Deserialize)]
struct Repository {
    id: u64,
    full_name: String,
}

#[derive(Deserialize)]
struct Workflow {
    id: u64,
    path: String,
}

#[derive(Deserialize)]
struct Run {
    id: u64,
    run_attempt: u64,
    workflow_id: u64,
    path: String,
    event: String,
    head_sha: String,
    head_branch: Option<String>,
    run_started_at: Option<String>,
    updated_at: Option<String>,
    repository: Repository,
    head_repository: Repository,
    status: String,
    conclusion: Option<String>,
}

fn timestamp(value: Option<&str>) -> Option<u64> {
    chrono::DateTime::parse_from_rfc3339(value?)
        .ok()?
        .timestamp_millis()
        .try_into()
        .ok()
}

impl Run {
    // Time hints never prove the identity or outcome of an attempt.
    fn elapsed_ms(&self, at: u64) -> Option<u64> {
        at.checked_sub(timestamp(self.run_started_at.as_deref())?)
            .filter(|ms| *ms <= crate::plan::DAY_MS)
    }

    fn duration_ms(&self) -> Option<u64> {
        self.elapsed_ms(timestamp(self.updated_at.as_deref())?)
            .filter(|ms| *ms > 0)
    }

    fn passed(
        &self,
        req: &Request<'_>,
        repo: &Repository,
        workflow: &Workflow,
        head: &str,
    ) -> Result<bool> {
        // A pull_request run may have tested a merge commit instead of head_sha.
        ensure!(
            self.id == req.run
                && self.run_attempt == req.attempt
                && self.event == "push"
                && self.head_sha == head
                && [&self.repository, &self.head_repository]
                    .iter()
                    .all(|r| { r.id == repo.id && r.full_name.eq_ignore_ascii_case(req.repo) }),
            "choose the current attempt of a push run for this repository and commit"
        );
        ensure!(
            self.workflow_id == workflow.id
                && (self.path == workflow.path
                    || self.head_branch.as_ref().is_some_and(|branch| {
                        !branch.is_empty() && self.path == format!("{}@{branch}", workflow.path)
                    })),
            "the run does not match the selected workflow"
        );
        match (self.status.as_str(), self.conclusion.as_deref()) {
            ("completed", Some("success")) => Ok(true),
            ("queued" | "in_progress" | "pending" | "waiting" | "requested", None) => Ok(false),
            _ => bail!("the workflow did not pass. Check the run on GitHub"),
        }
    }
}

#[derive(Deserialize)]
struct Job {
    id: u64,
    run_id: u64,
    run_attempt: u64,
    head_sha: String,
    name: String,
    status: String,
    conclusion: String,
}

#[derive(Deserialize)]
struct Page {
    total_count: usize,
    jobs: Vec<Job>,
}

fn verify_jobs(
    req: &Request<'_>,
    head: &str,
    mut fetch: impl FnMut(usize) -> Result<Page>,
) -> Result<usize> {
    let mut ids = BTreeSet::new();
    let mut passed = BTreeSet::new();
    let mut total = None;
    for page in 1..=JOB_LIMIT / PAGE {
        let data = fetch(page)?;
        let count = *total.get_or_insert(data.total_count);
        ensure!(
            (1..=JOB_LIMIT).contains(&count)
                && data.total_count == count
                && data.jobs.len() == PAGE.min(count - ids.len()),
            "expected a complete list of 1 to {JOB_LIMIT} jobs"
        );
        for job in data.jobs {
            ensure!(
                job.id != 0
                    && ids.insert(job.id)
                    && job.run_id == req.run
                    && job.run_attempt == req.attempt
                    && job.head_sha == head
                    && job_name(&job.name)
                    && job.status == "completed",
                "incomplete or conflicting job records"
            );
            if req.jobs.is_empty() || req.jobs.contains(job.name.as_str()) {
                ensure!(
                    job.conclusion == "success" && passed.insert(job.name),
                    "a selected job failed, was skipped, or has a duplicate name"
                );
            }
        }
        if ids.len() == count {
            ensure!(
                req.jobs.is_empty() || passed.len() == req.jobs.len(),
                "missing job"
            );
            return Ok(passed.len());
        }
    }
    bail!("too many jobs")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WorkflowTime {
    Estimate(u64),
    Samples(Vec<u64>),
}

impl WorkflowTime {
    fn valid(&self) -> bool {
        let range = 1..=crate::plan::DAY_MS;
        match self {
            Self::Estimate(ms) => range.contains(ms),
            Self::Samples(times) => {
                (history::MIN_SAMPLES..=history::MAX_SAMPLES).contains(&times.len())
                    && times.iter().all(|ms| range.contains(ms))
            }
        }
    }

    pub fn forecast(&self, learned: &[u64], age_ms: u64) -> Option<u64> {
        // Keep the configured inputs separate. They can include attempts
        // that this checkout later observes and must never count twice.
        history::workflow_ms(learned, age_ms).or_else(|| match self {
            Self::Estimate(ms) => Some(*ms),
            Self::Samples(times) => history::workflow_ms(times, age_ms),
        })
    }
}

/// A person can declare independent checks equivalent to named CI jobs.
/// A batch only joins work that is already in progress at discovery time.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub repo: String,
    pub workflow: String,
    pub checks: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_ms: Option<WorkflowTime>,
}

pub struct Observation {
    pub age_ms: u64,
    pub interval: Duration,
}

pub struct Watch {
    pub run: u64,
    pub attempt: u64,
    process: peer::Transport,
    elapsed: thread::JoinHandle<io::Result<u64>>,
    gh: Github,
    args: Vec<String>,
    repo: Repository,
    workflow: Workflow,
    head: String,
}

impl Watch {
    pub fn finish(mut self, root: &Path, head: &str) -> Result<(i32, u64, Option<u64>)> {
        let code = self.process.0.wait()?.code().unwrap_or(255);
        let elapsed = self
            .elapsed
            .join()
            .map_err(|_| anyhow!("Actions observer interrupted"))??;
        let mut workflow_ms = None;
        if code == 0 {
            // A rerun can replace a successful attempt while siblings finish.
            // Recheck the latest attempt against the identity seen at discovery.
            let req = request(&self.args)?;
            let latest: Run = self
                .gh
                .get(&format!("repos/{}/actions/runs/{}", req.repo, req.run))?;
            ensure!(
                self.head == head
                    && latest.passed(&req, &self.repo, &self.workflow, head)?
                    && checkout(root, req.repo)? == head,
                "the run or checkout changed while local checks ran"
            );
            workflow_ms = latest.duration_ms();
        }
        Ok((code, elapsed, workflow_ms))
    }
}

impl Policy {
    fn args(&self, run: u64, attempt: u64) -> Vec<String> {
        let mut args = vec![
            self.repo.clone(),
            self.workflow.clone(),
            run.to_string(),
            attempt.to_string(),
        ];
        args.extend(self.checks.values().flatten().cloned());
        args
    }

    pub fn validate(&self, jobs: &[crate::plan::Task]) -> Result<()> {
        request(&self.args(1, 1))?;
        ensure!(
            self.workflow_ms.as_ref().is_none_or(WorkflowTime::valid),
            "set workflow_ms to a duration or a list of 3 to 9 durations, each from 1 to 86400000 ms"
        );
        ensure!(
            !self.checks.is_empty(),
            "map a check to one or more Actions jobs"
        );
        for (name, selected) in &self.checks {
            let task = jobs
                .iter()
                .find(|j| &j.check == name)
                .context("unknown check in Actions mapping")?;
            ensure!(
                !selected.is_empty()
                    && task.needs.is_empty()
                    && task.cases.is_empty()
                    && !jobs.iter().any(|j| j.needs.contains(name)),
                "map only independent checks without per-case reports to Actions"
            );
        }
        Ok(())
    }

    pub fn active(
        &self,
        root: &Path,
        head: &str,
        prefer: impl FnOnce(Observation) -> Result<bool>,
    ) -> Result<Option<Watch>> {
        #[derive(Deserialize)]
        struct Candidates {
            total_count: usize,
            workflow_runs: Vec<Run>,
        }
        ensure!(
            checkout(root, &self.repo)? == head,
            "checkout changed before checking Actions"
        );
        let Some(gh) = Github::find(root)? else {
            eprintln!("vapor-grid: gh unavailable. Running the approved checks.");
            return Ok(None);
        };
        let Some((candidates, allowance)) = gh.read::<Candidates>(
            &format!(
                "repos/{}/actions/workflows/{}/runs?event=push&head_sha={head}&per_page=2",
                self.repo, self.workflow
            ),
            true,
        )?
        else {
            eprintln!("vapor-grid: Actions unavailable. Running the approved checks.");
            return Ok(None);
        };
        ensure!(
            candidates.workflow_runs.len() == candidates.total_count.min(2),
            "incomplete workflow list"
        );
        if candidates.total_count != 1 {
            return Ok(None);
        }
        let run = candidates
            .workflow_runs
            .into_iter()
            .next()
            .context("missing workflow")?;
        if run.status == "completed" {
            return Ok(None);
        }
        let args = self.args(run.id, run.run_attempt);
        let workflow = Workflow {
            id: run.workflow_id,
            path: format!(".github/workflows/{}", self.workflow),
        };
        // Repeat full repository, workflow, attempt and job verification in
        // the observer before accepting a result. It owns no build slot.
        ensure!(
            run.repository.id > 0
                && workflow.id > 0
                && !run.passed(&request(&args)?, &run.repository, &workflow, head)?,
            "unexpected workflow candidate"
        );
        // The observer will read the repository, workflow and run before
        // polling. A preview never reads GitHub and uses the normal interval.
        let now = history::millis();
        let Some(interval) = allowance.interval(now / 1000, 3) else {
            eprintln!(
                "vapor-grid: too few GitHub reads left to join. Running the approved checks."
            );
            return Ok(None);
        };
        if !prefer(Observation {
            age_ms: run.elapsed_ms(now).unwrap_or(0),
            interval,
        })? {
            return Ok(None);
        }
        let started = Instant::now();
        let mut process = peer::Transport(
            Command::new(env::current_exe()?)
                .arg("actions")
                .args(&args)
                .current_dir(root)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        // Do not announce success before the parent rechecks the attempt.
        // Timestamp the observer's EOF independently of local work. Dropping
        // the transport cancels the child and closes this pipe.
        let mut stdout = process.0.stdout.take().context("missing observer output")?;
        let elapsed = thread::Builder::new().spawn(move || {
            io::copy(&mut stdout, &mut io::sink())?;
            Ok(started.elapsed().as_millis() as u64)
        })?;
        eprintln!(
            "vapor-grid: joining Actions run {}, attempt {}",
            run.id, run.run_attempt
        );
        Ok(Some(Watch {
            process,
            run: run.id,
            attempt: run.run_attempt,
            elapsed,
            gh,
            args,
            repo: run.repository,
            workflow,
            head: run.head_sha,
        }))
    }
}

pub fn run(args: &[String]) -> Result<i32> {
    let req = request(args)?;
    ensure!(
        env::var("VAPOR_GRID_LOCAL").as_deref() != Ok("1"),
        "unset VAPOR_GRID_LOCAL to read Actions"
    );
    let root = env::current_dir()?;
    let head = checkout(&root, req.repo)?;
    let gh = Github::find(&root)?.context("install the GitHub CLI and sign in to GitHub.com")?;
    let wait = queue::settings()?.wait.min(MAX_WAIT);
    let base = format!("repos/{}", req.repo);
    let repo: Repository = gh.get(&base)?;
    ensure!(
        repo.id != 0 && repo.full_name.eq_ignore_ascii_case(req.repo),
        "unexpected repository"
    );
    let workflow: Workflow = gh.get(&format!("{base}/actions/workflows/{}", req.workflow))?;
    ensure!(
        workflow.id != 0 && workflow.path == format!(".github/workflows/{}", req.workflow),
        "unexpected workflow path"
    );
    // The latest run endpoint exposes any new attempt, including a rerun that
    // starts during pagination. Only the selected attempt supplies jobs.
    let run = format!("{base}/actions/runs/{}", req.run);
    let until = Instant::now() + wait;
    loop {
        let (current, allowance) = gh
            .read::<Run>(&run, true)?
            .context("cannot read GitHub Actions. Check gh auth status and repository access")?;
        if current.passed(&req, &repo, &workflow, &head)? {
            break;
        }
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            eprintln!("vapor-grid: the run is pending. Check its status on GitHub.");
            return Ok(75);
        }
        let Some(interval) = allowance.interval(history::millis() / 1000, 0) else {
            eprintln!("vapor-grid: too few GitHub reads left to keep polling. The run is pending.");
            return Ok(75);
        };
        thread::sleep(remaining.min(interval));
    }
    let count = verify_jobs(&req, &head, |page| {
        gh.get(&format!(
            "{run}/attempts/{}/jobs?per_page={PAGE}&page={page}",
            req.attempt
        ))
    })?;
    ensure!(
        gh.get::<Run>(&run)?.passed(&req, &repo, &workflow, &head)?
            && checkout(&root, req.repo)? == head,
        "the run or checkout changed"
    );
    let noun = if count == 1 { "job" } else { "jobs" };
    println!(
        "Verified {count} {noun} for {} at {head} in run {}, attempt {}.",
        req.repo, req.run, req.attempt
    );
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn forecast_uses_only_comparable_attempts_when_at_least_three_remain() {
        let hint = WorkflowTime::Samples(vec![110, 20, 120, 80, 30, 100, 40]);
        assert!(hint.valid());
        assert_eq!(hint.forecast(&[], 0), Some(80));
        assert_eq!(hint.forecast(&[], 40), Some(110));
        assert_eq!(hint.forecast(&[], 80), Some(110));
        // Two longer attempts cannot establish a new median. Passing the
        // full estimate back lets the planner apply its overdue rule.
        assert_eq!(hint.forecast(&[], 100), Some(80));
        assert_eq!(hint.forecast(&[], u64::MAX), Some(80));

        let scalar = WorkflowTime::Estimate(51);
        assert_eq!(scalar.forecast(&[1000, 1500], 40), Some(51));
        assert_eq!(hint.forecast(&[1000, 1500], 40), Some(110));
        for source in [scalar, hint] {
            let observed = [160, 20, 90, 50, 80];
            assert_eq!(source.forecast(&observed, 0), Some(80));
            assert_eq!(source.forecast(&observed, 50), Some(90));
            assert_eq!(source.forecast(&observed, 80), Some(80));
        }
    }

    #[test]
    fn elapsed_time_uses_the_attempt_start_and_drops_bad_intervals() {
        let mut run: Run = serde_json::from_value(json!({
            "id":1,"workflow_id":2,"path":"ci.yml","event":"push","run_attempt":2,
            "head_sha":"a","status":"in_progress","repository":{"id":1,"full_name":"a/b"},
            "head_repository":{"id":1,"full_name":"a/b"},
            "created_at":"2020-01-01T00:00:00Z","run_started_at":"2026-12-31T23:59:40Z",
            "updated_at":"2027-01-01T00:00:10Z"
        }))
        .unwrap();
        assert_eq!(run.duration_ms(), Some(30_000));
        assert_eq!(run.elapsed_ms(12), None);
        for time in [
            None,
            Some("invalid"),
            Some("1960-01-01T00:00:00Z"),
            Some("2026-01-01T00:00:00Z"),
            Some("2027-01-01T00:00:11Z"),
        ] {
            run.run_started_at = time.map(String::from);
            assert_eq!(run.duration_ms(), None);
        }
    }

    #[test]
    fn api_paths_only_accept_identifiers() {
        let input = ["org/repo", "ci.yaml", "91", "1", "Linux (a, b)"].map(str::to_owned);
        assert!(request(&input).is_ok());
        for (key, bad) in [
            (0, "org/../repo"),
            (0, "org/repo?extra=1"),
            (0, "https://github.com/org/repo"),
            (1, "../ci.yml"),
            (1, "ci.yml@main"),
            (1, "%2e%2e.yml"),
            (2, "0"),
            (2, "18446744073709551616"),
            (3, "01"),
            (3, "+1"),
            (4, ""),
            (4, "test\nother"),
        ] {
            let mut changed = input.clone();
            changed[key] = bad.into();
            assert!(request(&changed).is_err());
        }
        let mut repeated = input.to_vec();
        repeated.push(input[4].clone());
        assert!(request(&repeated).is_err());
    }

    #[test]
    fn require_a_single_github_com_origin() {
        for url in [
            "git@github.com:ORG/repo.git",
            "https://github.com/org/repo",
            "ssh://git@github.com/org/repo.git",
        ] {
            assert!(origin_matches(url, "org/repo"));
        }
        for url in [
            "https://github.com@other.invalid/org/repo",
            "https://github.com/org/repo.git/other",
            "https://github.com/org/repo\nhttps://github.com/org/repo",
            "https://github.com/org/other",
            "git@builder:org/repo.git",
        ] {
            assert!(!origin_matches(url, "org/repo"));
        }
    }

    #[test]
    fn require_complete_successful_job_records_for_the_attempt() {
        let args = ["org/repo", "ci.yml", "25", "2"].map(str::to_owned);
        let req = request(&args).unwrap();
        let original = json!({"total_count": 1, "jobs": [{
            "id": 1, "name": "test", "run_id": 25, "run_attempt": 2,
            "head_sha": "abc", "status": "completed", "conclusion": "success"
        }]});
        let verify =
            |page: &Value| verify_jobs(&req, "abc", |_| Ok(serde_json::from_value(page.clone())?));
        assert_eq!(verify(&original).unwrap(), 1);
        for (key, value) in [
            ("id", json!(0)),
            ("run_id", json!(26)),
            ("run_attempt", json!(1)),
            ("head_sha", json!("other")),
            ("status", json!("in_progress")),
            ("conclusion", json!("cancelled")),
            ("conclusion", json!("skipped")),
            ("conclusion", Value::Null),
        ] {
            let mut page = original.clone();
            page["jobs"][0][key] = value;
            assert!(verify(&page).is_err());
        }
        assert!(verify(&json!({"total_count":0, "jobs":[]})).is_err());
        let mut duplicate = original["jobs"][0].clone();
        duplicate["name"] = json!("other");
        assert!(verify(&json!({"total_count":2,"jobs":[original["jobs"][0],duplicate]})).is_err());
    }
}

//! Bounded, private measurements. A timing estimate never serves as a result.
use crate::{config, platform};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process, thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn attempt() -> String {
    format!(
        "{}-{}",
        process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    )
}

fn folder() -> Result<PathBuf> {
    let path = platform::state()?;
    config::directory(&path, true)?;
    Ok(path)
}

fn load<T: DeserializeOwned + Default>(file: &Path) -> Result<T> {
    match file.symlink_metadata() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
        Ok(m) => {
            ensure!(
                m.is_file() && m.len() <= 4 * 1024 * 1024,
                "invalid Grid history file"
            );
            Ok(serde_json::from_slice(&fs::read(file)?)?)
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Sample {
    pub batch: String,
    pub attempt: String,
    pub revision: String,
    pub check: String,
    pub target: String,
    pub timestamp_ms: u64,
    pub wait_ms: u64,
    pub elapsed_ms: u64,
    pub outcome: String,
    pub code: i32,
    pub recipe: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actions: Option<[u64; 2]>,
}

impl Sample {
    pub fn record(self) -> Result<()> {
        let dir = folder()?;
        let _guard = config::lock(&dir.join("history.lock"))?;
        let file = dir.join("history.json");
        let mut samples: Vec<Sample> = load(&file)?;
        samples.push(self);
        if samples.len() > 1024 {
            samples.drain(..samples.len() - 1024);
        }
        config::atomic(&file, &serde_json::to_vec(&samples)?)
    }
}

fn read() -> Result<Vec<Sample>> {
    load(&folder()?.join("history.json"))
}

pub fn show(name: &str) -> Result<()> {
    let selected: Vec<_> = read()?.into_iter().filter(|s| s.batch == name).collect();
    println!("{}", serde_json::to_string_pretty(&selected)?);
    Ok(())
}

pub fn estimates(recipe: &str) -> Result<BTreeMap<(String, String), u64>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    let now = millis();
    for row in read()?.into_iter().rev() {
        if row.recipe != recipe
            || row.actions.is_some()
            || row.outcome != "passed"
            || row.timestamp_ms > now
            || now - row.timestamp_ms > 7 * 86_400_000
        {
            continue;
        }
        let seen = groups.entry((row.check, row.target)).or_default();
        if seen.len() < 9 {
            seen.push(row.elapsed_ms.max(1));
        }
    }
    Ok(groups
        .into_iter()
        .filter_map(|(key, mut times)| {
            if times.len() < 3 {
                return None;
            }
            times.sort_unstable();
            Some((key, times[times.len() / 2]))
        })
        .collect())
}

#[derive(Serialize, Deserialize)]
struct Run {
    key: String,
    id: String,
    pid: u32,
    start: Option<u64>,
    result: Option<i32>,
    updated: u64,
}

impl Run {
    fn active(&self) -> bool {
        self.result.is_none()
            && platform::started(self.pid)
                .is_some_and(|s| s == 0 || self.start.is_none_or(|t| t == 0 || t == s))
    }
}

// A follower keeps the specific attempt id it observed. Even an immediate new
// run with the same key cannot replace the result it is waiting for.
fn change<T>(f: impl FnOnce(&mut Vec<Run>) -> Result<T>) -> Result<T> {
    let dir = folder()?;
    let _guard = config::lock(&dir.join("joins.lock"))?;
    let file = dir.join("joins.json");
    let mut runs: Vec<Run> = load(&file)?;
    runs.retain(|r| millis().saturating_sub(r.updated) < 120_000 || r.active());
    let value = f(&mut runs)?;
    ensure!(runs.len() <= 4096, "too many concurrent subscriptions");
    config::atomic(&file, &serde_json::to_vec(&runs)?)?;
    Ok(value)
}

pub enum Subscription {
    Leader,
    Joining(String),
}

pub fn claim(key: &str, id: &str) -> Result<Subscription> {
    change(|runs| {
        if let Some(r) = runs.iter().find(|r| r.key == key && r.active()) {
            return Ok(Subscription::Joining(r.id.clone()));
        }
        let pid = process::id();
        runs.push(Run {
            key: key.into(),
            id: id.into(),
            pid,
            start: platform::started(pid),
            result: None,
            updated: millis(),
        });
        Ok(Subscription::Leader)
    })
}

pub fn complete(id: &str, code: i32) -> Result<()> {
    change(|runs| {
        let run = runs
            .iter_mut()
            .find(|r| r.id == id && r.pid == process::id() && r.result.is_none())
            .context("the batch subscription changed")?;
        run.updated = millis();
        run.result = Some(code);
        Ok(())
    })
}

pub fn join(id: &str, wait: Duration) -> Result<i32> {
    let file = folder()?.join("joins.json");
    eprintln!("vapor-grid: joining batch {id}");
    let start = Instant::now();
    loop {
        let runs: Vec<Run> = load(&file)?;
        if let Some(r) = runs.iter().find(|r| r.id == id) {
            if let Some(code) = r.result {
                return Ok(code);
            }
            if r.active() && start.elapsed() < wait {
                thread::sleep(Duration::from_millis(100).min(wait.saturating_sub(start.elapsed())));
                continue;
            }
        }
        eprintln!(
            "vapor-grid: no outcome from batch {id}. Check the original run before retrying."
        );
        return Ok(255);
    }
}

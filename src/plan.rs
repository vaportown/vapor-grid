//! Pure placement of approved checks. Time is measured from the current decision.
use crate::config;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap as Map, BTreeSet as Set};

pub const LOCAL: &str = "local";
pub const MAX_JOBS: usize = 256;
pub const DAY_MS: u64 = 86_400_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub jobs: Vec<Task>,
    #[serde(default)]
    pub slots: Map<String, usize>,
    #[serde(default)]
    pub share: bool,
    #[serde(default)]
    pub environment: String,
    #[serde(default)]
    pub actions: Option<crate::actions::Policy>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub check: String,
    #[serde(default)]
    pub needs: Vec<String>,
    #[serde(default)]
    pub cases: Vec<String>,
    #[serde(default = "local")]
    pub on: Map<String, u64>,
}

fn local() -> Map<String, u64> {
    Map::from([(LOCAL.to_owned(), 1_000)])
}

#[derive(Clone, Debug, Serialize)]
pub struct Step {
    pub check: String,
    pub target: String,
    pub start_ms: u64,
    pub finish_ms: u64,
}

impl Step {
    pub fn duration(&self) -> u64 {
        self.finish_ms - self.start_ms
    }
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub done: Set<String>,
    pub running: Map<String, (String, u64)>,
    pub blocked: Set<(String, String)>,
    pub lanes: Map<String, String>,
    pub estimates: Map<(String, String), u64>,
    pub workflow_ms: Option<u64>,
    pub local: LocalCapacity,
}

/// Resources available after other processes' reservations. Unlike a fixed
/// slot count, two small jobs may fit where a small and a large job cannot.
#[derive(Clone, Default)]
pub struct LocalCapacity {
    pub gb: f64,
    pub slots: u64,
    pub requests: Map<String, f64>,
    pub active: Vec<(u64, f64)>,
}

impl LocalCapacity {
    fn earliest(&self, prior: &[Step], id: &str, host: &str, mut at: u64) -> u64 {
        if host != LOCAL || self.requests.is_empty() {
            return at;
        }
        // Earlier decisions occupy their resources until completion. Allow
        // waiting for those releases to compete with a slower destination.
        loop {
            let mut gb = self.requests[id];
            let mut count = 1;
            let mut next = u64::MAX;
            for &(end, mem) in &self.active {
                if end > at {
                    gb += mem;
                    count += 1;
                    next = next.min(end);
                }
            }
            for step in prior {
                if step.target == LOCAL && step.finish_ms > at {
                    gb += self.requests[&step.check];
                    count += 1;
                    next = next.min(step.finish_ms);
                }
            }
            if next == u64::MAX || (gb <= self.gb && count <= self.slots) {
                return at;
            }
            at = next;
        }
    }
}

type Choices<'a> = (&'a Task, Vec<(&'a str, u64)>, u64);

/// A greedy first assignment can strand work on its only eligible host.
/// Try other placements on small graphs, stopping at a fixed number of
/// decisions so frequent re-planning has a bounded cost.
struct Search<'a> {
    slots: Map<&'a str, Vec<u64>>,
    lanes: Map<&'a str, u64>,
    finish: Map<&'a str, u64>,
    choices: Vec<Choices<'a>>,
    lane_of: &'a Map<String, String>,
    local: &'a LocalCapacity,
    remaining: usize,
    best: Vec<Step>,
    bound: u64,
}

impl Search<'_> {
    fn improve(&mut self, partial: &mut Vec<Step>) {
        if self.remaining == 0 {
            return;
        }
        self.remaining -= 1;
        if partial.len() == self.best.len() {
            let end = partial.iter().map(|s| s.finish_ms).max().unwrap_or(0);
            if end < self.bound {
                self.best.clone_from(partial);
                self.bound = end;
            }
            return;
        }
        for i in 0..self.choices.len() {
            let job = self.choices[i].0;
            if self.finish.contains_key(job.check.as_str()) {
                continue;
            }
            let lane = self.lane_of.get(&job.check).map(String::as_str);
            let mut ready = lane.and_then(|k| self.lanes.get(k)).copied().unwrap_or(0);
            if !job.needs.iter().all(|n| {
                let Some(&end) = self.finish.get(n.as_str()) else {
                    return false;
                };
                ready = ready.max(end);
                true
            }) {
                continue;
            }
            for k in 0..self.choices[i].1.len() {
                let (host, ms) = self.choices[i].1[k];
                let (slot, &free) = self.slots[host]
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, s)| **s)
                    .unwrap();
                let start = self
                    .local
                    .earliest(partial, &job.check, host, ready.max(free));
                // Every schedule has a chronological order. Simultaneous starts
                // commute, so visit those in name order only.
                if start + ms >= self.bound
                    || partial
                        .last()
                        .is_some_and(|prev| (prev.start_ms, &prev.check) > (start, &job.check))
                {
                    continue;
                }
                let end = start + ms;
                let prior = lane.and_then(|l| self.lanes.insert(l, end));
                self.finish.insert(&job.check, end);
                self.slots.get_mut(host).unwrap()[slot] = end;
                partial.push(Step {
                    check: job.check.clone(),
                    target: host.into(),
                    start_ms: start,
                    finish_ms: end,
                });
                self.improve(partial);
                partial.pop();
                self.slots.get_mut(host).unwrap()[slot] = free;
                self.finish.remove(job.check.as_str());
                if let Some(l) = lane {
                    if let Some(old) = prior {
                        self.lanes.insert(l, old);
                    } else {
                        self.lanes.remove(l);
                    }
                }
                if self.remaining == 0 {
                    return;
                }
            }
        }
    }
}

impl Batch {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=MAX_JOBS).contains(&self.jobs.len()),
            "use 1 to {MAX_JOBS} checks"
        );
        ensure!(
            !self.share || config::name(&self.environment, 128),
            "sharing needs a versioned environment name"
        );
        let mut all = Set::new();
        let mut cases = Set::new();
        let mut hosts = Set::new();
        for j in &self.jobs {
            ensure!(
                config::name(&j.check, 80) && all.insert(&j.check),
                "invalid or repeated check"
            );
            ensure!(!j.on.is_empty(), "choose a destination for {}", j.check);
            for (name, ms) in &j.on {
                ensure!(
                    config::name(name, 253) && (1..=DAY_MS).contains(ms),
                    "invalid host or duration"
                );
                hosts.insert(name);
            }
            for case in &j.cases {
                ensure!(
                    config::name(case, 160) && cases.insert(case),
                    "case names must be unique across the batch"
                );
            }
        }
        ensure!(
            hosts.len() <= 32
                && self
                    .slots
                    .iter()
                    .all(|(h, n)| hosts.contains(h) && (1..=32).contains(n))
                && hosts
                    .iter()
                    .map(|h| self.slots.get(*h).copied().unwrap_or(1))
                    .sum::<usize>()
                    <= 64,
            "use up to 32 destinations and 64 slots, at most 32 per destination"
        );
        for j in &self.jobs {
            let mut seen = Set::new();
            ensure!(
                j.needs.iter().all(|s| all.contains(s) && seen.insert(s)),
                "missing or repeated prerequisite of {}",
                j.check
            );
        }
        if let Some(policy) = &self.actions {
            policy.validate(&self.jobs)?;
        }
        self.order()?;
        Ok(())
    }

    fn order(&self) -> Result<Vec<&Task>> {
        let mut sorted = Vec::new();
        let mut seen = Set::new();
        while sorted.len() != self.jobs.len() {
            let before = sorted.len();
            for job in &self.jobs {
                if !seen.contains(&job.check) && job.needs.iter().all(|n| seen.contains(n)) {
                    sorted.push(job);
                    seen.insert(&job.check);
                }
            }
            ensure!(sorted.len() > before, "dependency cycle in batch");
        }
        Ok(sorted)
    }

    /// Re-plan on every completion or refusal. A reservation occupies one slot
    /// on its host and the same logical lane across every other host.
    pub fn plan(&self, state: &Snapshot) -> Result<Vec<Step>> {
        let mut slots: Map<&str, Vec<u64>> = Map::new();
        let mut lanes: Map<&str, u64> = Map::new();
        let mut finish: Map<&str, u64> = Map::new();
        let mut tasks = Vec::new();
        let mut tails: Map<&str, u64> = Map::new();
        let lane = |job: &Task| state.lanes.get(&job.check).map(String::as_str);
        for j in self.order()?.into_iter().rev() {
            let mut times = Vec::new();
            for (host, &initial) in &j.on {
                slots
                    .entry(host)
                    .or_insert_with(|| vec![0; self.slots.get(host).copied().unwrap_or(1)]);
                let key = (j.check.clone(), host.clone());
                if !state.blocked.contains(&key) {
                    let ms = state
                        .estimates
                        .get(&key)
                        .copied()
                        .unwrap_or(initial)
                        .clamp(1, DAY_MS);
                    times.push((host.as_str(), ms));
                }
            }
            if state.done.contains(&j.check) {
                finish.insert(&j.check, 0);
                continue;
            }
            if let Some((host, remaining)) = state.running.get(&j.check) {
                let slot = slots
                    .get_mut(host.as_str())
                    .and_then(|v| v.iter_mut().find(|s| **s == 0));
                *slot.ok_or_else(|| anyhow::anyhow!("invalid running reservation"))? =
                    (*remaining).max(1);
                finish.insert(&j.check, *remaining);
                if let Some(key) = lane(j) {
                    lanes.insert(key, *remaining);
                }
                continue;
            }
            // An unavailable destination also blocks descendants. Independent
            // components can make progress while this one waits for capacity.
            if let Some(shortest) = times.iter().map(|(_, t)| *t).min() {
                let tail = tails.get(j.check.as_str()).copied().unwrap_or(0) + shortest;
                for n in &j.needs {
                    let entry = tails.entry(n).or_default();
                    *entry = (*entry).max(tail);
                }
                tasks.push((j, times, tail));
            }
        }
        let search =
            (tasks.len() <= 8 && tasks.iter().all(|(_, times, _)| times.len() <= 4)).then(|| {
                Search {
                    slots: slots.clone(),
                    lanes: lanes.clone(),
                    finish: finish.clone(),
                    choices: tasks.clone(),
                    lane_of: &state.lanes,
                    local: &state.local,
                    remaining: 12_000,
                    best: Vec::new(),
                    bound: u64::MAX,
                }
            });
        let mut steps = Vec::new();
        while !tasks.is_empty() {
            // Prefer ready work with a long dependency chain, then work with
            // fewer eligible destinations. Break remaining ties by check name.
            let mut next = None;
            for (i, (j, times, tail)) in tasks.iter().enumerate() {
                let mut ready = lane(j).and_then(|key| lanes.get(key)).copied().unwrap_or(0);
                let known = j.needs.iter().all(|n| {
                    if let Some(&time) = finish.get(n.as_str()) {
                        ready = ready.max(time);
                        true
                    } else {
                        false
                    }
                });
                if !known {
                    continue;
                }
                let Some((end, _, start, host, slot)) = times
                    .iter()
                    .filter_map(|&(h, ms)| {
                        let (k, &free) = slots[h].iter().enumerate().min_by_key(|(_, v)| **v)?;
                        let begin = state.local.earliest(&steps, &j.check, h, ready.max(free));
                        Some((begin + ms, h != LOCAL, begin, h, k))
                    })
                    .min()
                else {
                    continue;
                };
                let key = (
                    start,
                    std::cmp::Reverse(*tail),
                    times.len(),
                    j.check.as_str(),
                    end,
                    host,
                    slot,
                    i,
                );
                if next.is_none_or(|old| key < old) {
                    next = Some(key);
                }
            }
            let Some((start, _, _, _, end, host, slot, i)) = next else {
                break;
            };
            let (job, _, _) = tasks.swap_remove(i);
            finish.insert(&job.check, end);
            slots.get_mut(host).unwrap()[slot] = end;
            if let Some(key) = lane(job) {
                lanes.insert(key, end);
            }
            steps.push(Step {
                check: job.check.clone(),
                target: host.into(),
                start_ms: start,
                finish_ms: end,
            });
        }
        if let Some(mut search) = search
            && steps.len() >= 2
            && steps.len() == search.choices.len()
        {
            search.bound = steps.iter().map(|s| s.finish_ms).max().unwrap();
            search.best = steps;
            search.improve(&mut Vec::new());
            Ok(search.best)
        } else {
            Ok(steps)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Batch {
        serde_json::from_value(serde_json::json!({"jobs":[
            {"check":"small","on":{"local":10,"linux":20}},
            {"check":"compile","on":{"local":500,"linux":200}},
            {"check":"test","needs":["compile"],"on":{"linux":100}},
            {"check":"sign","needs":["test","small"]}
        ]}))
        .unwrap()
    }

    #[test]
    fn critical_path_waits_for_exact_inputs() {
        let b = fixture();
        b.validate().unwrap();
        let s = b.plan(&Snapshot::default()).unwrap();
        assert_eq!(
            (&*s[0].check, &*s[0].target, s[0].start_ms),
            ("compile", "linux", 0)
        );
        assert_eq!(
            (&*s[1].check, &*s[1].target, s[1].start_ms),
            ("small", "local", 0)
        );
        assert_eq!((s[2].start_ms, s[3].start_ms), (200, 300));
    }

    #[test]
    fn refusal_leaves_independent_tasks_and_a_busy_lane_blocks_both_hosts() {
        let mut state = Snapshot::default();
        state.blocked.insert(("compile".into(), "linux".into()));
        state.blocked.insert(("compile".into(), "local".into()));
        let s = fixture().plan(&state).unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].check, "small");
        state.blocked.clear();
        state.running.insert("compile".into(), ("linux".into(), 80));
        for id in ["compile", "small"] {
            state.lanes.insert(id.into(), "shared".into());
        }
        let s = fixture().plan(&state).unwrap();
        assert!(s.iter().all(|e| e.start_ms >= 80));
        assert_eq!(
            s.iter().map(|e| e.check.as_str()).collect::<Set<_>>(),
            Set::from(["small", "sign", "test"])
        );
    }

    #[test]
    fn learns_from_durations_and_replans_remaining_work() {
        let mut state = Snapshot::default();
        state
            .estimates
            .insert(("compile".into(), "linux".into()), 700);
        let p = fixture().plan(&state).unwrap();
        assert_eq!(p[0].target, "local");
        state.done.insert("compile".into());
        let p = fixture().plan(&state).unwrap();
        assert_eq!(p.len(), 3);
        assert_eq!(p[0].check, "test");
        assert_eq!(p[0].start_ms, 0);
    }

    #[test]
    fn waiting_for_known_releases_competes_with_a_faster_start_elsewhere() {
        let b: Batch = serde_json::from_value(serde_json::json!({"jobs":[
            {"check":"flex","on":{"local":10,"west":65}}
        ]}))
        .unwrap();
        let mut state = Snapshot::default();
        state.local.requests.insert("flex".into(), 1.);
        state.local.gb = 2.;
        state.local.slots = 3;
        state.local.active = vec![(95, 0.75), (20, 0.5)];
        let plan = |s: &Snapshot| {
            let choice = b.plan(s).unwrap().pop().unwrap();
            (choice.target, choice.finish_ms)
        };
        assert_eq!(plan(&state), ("local".into(), 30));
        state.local.slots = 1;
        assert_eq!(plan(&state), ("west".into(), 65));
        state.local.slots = 3;
        state.local.gb = 1.5;
        assert_eq!(plan(&state), ("west".into(), 65));
        state.local.active.clear();
        assert_eq!(plan(&state), ("local".into(), 10));
    }

    #[test]
    fn keep_a_scarce_slot_free_for_a_pinned_job() {
        let b: Batch = serde_json::from_value(serde_json::json!({"jobs":[
            {"check":"long","on":{"local":100,"east":101}},
            {"check":"pinned","on":{"local":99}}
        ]}))
        .unwrap();
        let result = b.plan(&Snapshot::default()).unwrap();
        assert!(result.iter().all(|s| s.start_ms == 0));
        assert_eq!(
            result.iter().find(|s| s.check == "long").unwrap().target,
            "east"
        );
        assert_eq!(result.iter().map(|s| s.finish_ms).max(), Some(101));
    }

    #[test]
    fn small_host_assignments_match_a_brute_force_oracle() {
        for seed in 0..40u64 {
            let jobs = (0..5u64)
                .map(|i| {
                    serde_json::json!({
                        "check":format!("case-{i}"),
                        "on":{"local":1+(seed*7+i*11)%23,"peer":1+(seed*13+i*5)%19}
                    })
                })
                .collect::<Vec<_>>();
            let b: Batch = serde_json::from_value(serde_json::json!({"jobs":jobs})).unwrap();
            let optimum = (0usize..32)
                .map(|mask| {
                    let mut loads = [0, 0];
                    for (i, j) in b.jobs.iter().enumerate() {
                        let target: usize = (mask >> i) & 1;
                        loads[target] += j.on[["local", "peer"][target]];
                    }
                    loads[0].max(loads[1])
                })
                .min();
            let s = b.plan(&Snapshot::default()).unwrap();
            assert_eq!(s.iter().map(|e| e.finish_ms).max(), optimum);
        }
    }
}

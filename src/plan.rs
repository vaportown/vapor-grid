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

impl Task {
    fn ready(&self, finish: &Map<&str, u64>) -> Option<u64> {
        self.needs.iter().try_fold(0_u64, |at, dep| {
            finish.get(dep.as_str()).map(|&end| at.max(end))
        })
    }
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
    /// In-flight destination and remaining milliseconds. Zero means overdue.
    pub running: Map<String, (String, u64)>,
    pub budgets: Map<String, std::time::Duration>,
    pub blocked: Set<(String, String)>,
    pub lanes: Map<String, String>,
    pub estimates: Map<(String, String), u64>,
    pub workflow_ms: Option<u64>,
    pub local: LocalCapacity,
}

impl Snapshot {
    pub fn release(remaining: u64) -> u64 {
        if remaining == 0 { u64::MAX } else { remaining }
    }

    fn finish(&self, id: &str, ready: u64, start: u64, duration: u64) -> Option<u64> {
        // A zero wait permits immediate work. A busy slot with no predicted
        // release is unavailable, regardless of the wait limit.
        // Waiting for prerequisites does not consume an admission budget.
        if start > ready
            && self
                .budgets
                .get(id)
                .is_some_and(|budget| std::time::Duration::from_millis(start - ready) >= *budget)
        {
            return None;
        }
        start.checked_add(duration)
    }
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
            if gb <= self.gb && count <= self.slots {
                return at;
            }
            if next == u64::MAX {
                return u64::MAX;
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
    state: &'a Snapshot,
    delayable: Set<&'a str>,
    remaining: usize,
    best: Vec<Step>,
    bound: u64,
}

/// Split independent work between two slots. Each row has one cost per
/// destination. A missing cost forbids that assignment. An unused slot
/// contributes zero, even when it starts late. Keep only finish times
/// for which no other prefix is as fast on both slots. A set bit sends
/// the corresponding item to the second slot. Keep the caller's plan
/// when the search budget runs out or no assignment improves its bound.
pub(crate) fn split_pair(
    ready: [u64; 2],
    costs: impl Iterator<Item = [Option<u64>; 2]>,
    bound: u64,
) -> Option<u64> {
    let mut frontier = vec![(0_u64, 0_u64, 0_u64)];
    let mut budget = 65_536;
    for (i, [left, right]) in costs.enumerate() {
        if i >= u64::BITS as usize || frontier.is_empty() || frontier.len() > budget {
            return None;
        }
        budget -= frontier.len();
        let mut next = Vec::new();
        for (a, b, mask) in frontier {
            if let Some(end) = left.and_then(|ms| a.max(ready[0]).checked_add(ms))
                && end < bound
            {
                next.push((end, b, mask));
            }
            if let Some(end) = right.and_then(|ms| b.max(ready[1]).checked_add(ms))
                && end < bound
            {
                next.push((a, end, mask | (1 << i)));
            }
        }
        next.sort_unstable();
        let mut fastest = bound;
        next.retain(|&(_, b, _)| {
            if b >= fastest {
                return false;
            }
            fastest = b;
            true
        });
        frontier = next;
    }
    frontier
        .into_iter()
        .min_by_key(|&(a, b, _)| a.max(b))
        .map(|(_, _, mask)| mask)
}

#[derive(Clone, Copy)]
enum Priority {
    CriticalPath,
    AlternativeCost,
    Deadline,
    Pair(u64),
}

fn last_finish(steps: &[Step]) -> u64 {
    steps.iter().map(|s| s.finish_ms).max().unwrap_or(0)
}

impl Search<'_> {
    fn pair_mask(&self) -> Option<u64> {
        // With one slot on each host, finishing a check frees that slot.
        // Consider only independent work. Any lane conflicts or admission
        // limits are checked again by the regular scheduler.
        if self.slots.len() != 2
            || self.slots.values().any(|s| s.len() != 1)
            || !(9..=64).contains(&self.choices.len())
            || self
                .choices
                .iter()
                .any(|(j, _, _)| j.ready(&self.finish) != Some(0))
        {
            return None;
        }
        let mut hosts = self.slots.iter();
        let (&left, a) = hosts.next()?;
        let (_, b) = hosts.next()?;
        let costs = self.choices.iter().map(|(_, times, _)| {
            let mut pair = [None; 2];
            for &(host, ms) in times {
                pair[usize::from(host != left)] = Some(ms);
            }
            pair
        });
        split_pair([a[0], b[0]], costs, self.bound)
    }

    fn greedy(&self, priority: Priority) -> Vec<Step> {
        let state = self.state;
        let lane = |job: &Task| state.lanes.get(&job.check).map(String::as_str);
        let mut tasks = self.choices.clone();
        if let Priority::Pair(mask) = priority {
            // Destinations and slots both follow the same sorted map order.
            // A pinned check already has the only legal destination.
            for (i, (_, times, _)) in tasks.iter_mut().enumerate() {
                if times.len() == 2 {
                    times.swap_remove(1 - ((mask >> i) & 1) as usize);
                }
            }
        }
        let mut slots = self.slots.clone();
        let mut lanes = self.lanes.clone();
        let mut finish = self.finish.clone();
        let mut steps = Vec::new();
        while !tasks.is_empty() {
            let mut next = None;
            for (i, (j, times, tail)) in tasks.iter().enumerate() {
                let Some(ready) = j.ready(&finish) else {
                    continue;
                };
                let earliest =
                    ready.max(lane(j).and_then(|key| lanes.get(key)).copied().unwrap_or(0));
                let mut best = None;
                let mut other = u64::MAX;
                for &(h, ms) in times {
                    let (k, &free) = slots[h]
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, v)| **v)
                        .unwrap();
                    let begin = state
                        .local
                        .earliest(&steps, &j.check, h, earliest.max(free));
                    let Some(end) = state.finish(&j.check, ready, begin, ms) else {
                        continue;
                    };
                    let choice = (end, h != LOCAL, begin, h, k);
                    if best.is_none_or(|b| choice < b) {
                        if let Some(previous) = best.replace(choice) {
                            other = previous.0;
                        }
                    } else {
                        other = other.min(end);
                    }
                }
                let Some((end, _, start, host, slot)) = best else {
                    continue;
                };
                // Prefer a long chain on ties. An unavailable alternative costs
                // more than any delay, regardless of the first choice's cost.
                let rank = match priority {
                    Priority::CriticalPath => (0, 0),
                    Priority::AlternativeCost if other == u64::MAX => (0, 0),
                    Priority::AlternativeCost => (1, u64::MAX - (other - end)),
                    Priority::Deadline | Priority::Pair(_) => {
                        let due = state.budgets.get(&j.check).map_or(u64::MAX, |budget| {
                            ready.saturating_add(
                                u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
                            )
                        });
                        (due, end)
                    }
                };
                let key = (
                    start,
                    rank,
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
            let Some((start, _, _, _, _, end, host, slot, i)) = next else {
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
        // Assigning a pinned job to a future slot can make a second task
        // prefer an idle peer. Keep every immediate start in the first wave.
        steps.sort_by_key(|step| step.start_ms);
        steps
    }

    fn compare(&mut self, priority: Priority) {
        let candidate = self.greedy(priority);
        if candidate.len() == self.choices.len() && last_finish(&candidate) < self.bound {
            self.bound = last_finish(&candidate);
            self.best = candidate;
        }
    }

    // Starting a prerequisite early can start its child's admission clock
    // too soon. Compare later releases as well as the earliest start.
    fn later(&self, id: &str, start: u64) -> Vec<u64> {
        if !self.delayable.contains(id) {
            return Vec::new();
        }
        let mut times: Vec<_> = self
            .finish
            .values()
            .copied()
            .filter(|&end| start < end && end < self.bound)
            .collect();
        times.sort_unstable();
        times.dedup();
        times
    }

    fn improve(&mut self, partial: &mut Vec<Step>) {
        if self.remaining == 0 {
            return;
        }
        self.remaining -= 1;
        if partial.len() == self.choices.len() {
            let end = last_finish(partial);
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
            let lane = self.state.lanes.get(&job.check).map(String::as_str);
            let Some(ready) = job.ready(&self.finish) else {
                continue;
            };
            let earliest = ready.max(lane.and_then(|k| self.lanes.get(k)).copied().unwrap_or(0));
            for k in 0..self.choices[i].1.len() {
                let (host, ms) = self.choices[i].1[k];
                let (slot, &free) = self.slots[host]
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, s)| **s)
                    .unwrap();
                let start =
                    self.state
                        .local
                        .earliest(partial, &job.check, host, earliest.max(free));
                for start in std::iter::once(start).chain(self.later(&job.check, start)) {
                    let Some(end) = self.state.finish(&job.check, ready, start, ms) else {
                        continue;
                    };
                    // Every schedule has a chronological order. Simultaneous starts
                    // commute, so visit those in name order only.
                    if end >= self.bound
                        || partial
                            .last()
                            .is_some_and(|prev| (prev.start_ms, &prev.check) > (start, &job.check))
                    {
                        continue;
                    }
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
                let end = Snapshot::release(*remaining);
                *slot.ok_or_else(|| anyhow::anyhow!("invalid running reservation"))? = end;
                finish.insert(&j.check, end);
                if let Some(key) = lane(j) {
                    lanes.insert(key, end);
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
        let mut search = Search {
            slots,
            lanes,
            finish,
            choices: tasks,
            state,
            delayable: Set::new(),
            remaining: 12_000,
            best: Vec::new(),
            bound: u64::MAX,
        };
        // Preserve the critical path plan unless a complete alternative
        // finishes sooner. A partial plan can still run independent checks.
        search.best = search.greedy(Priority::CriticalPath);
        let tasks = &search.choices;
        if search.best.len() == tasks.len() {
            search.bound = last_finish(&search.best);
        }
        if tasks.len() >= 2 && tasks.iter().any(|(_, times, _)| times.len() > 1) {
            search.compare(Priority::AlternativeCost);
        }
        if search.best.len() < search.choices.len() {
            search.compare(Priority::Deadline);
        }
        if let Some(mask) = search.pair_mask() {
            search.compare(Priority::Pair(mask));
        }
        let tasks = &search.choices;
        if (2..=8).contains(&tasks.len()) && tasks.iter().all(|(_, times, _)| times.len() <= 4) {
            // Even serial placement fits within this horizon. Only a
            // shorter child budget can justify delaying a prerequisite.
            let active = state.running.values().map(|&(_, ms)| ms).max().unwrap_or(0);
            let horizon = tasks.iter().fold(active, |end, (_, times, _)| {
                end.saturating_add(times.iter().map(|&(_, ms)| ms).max().unwrap_or(0))
            });
            search.delayable = tasks
                .iter()
                .filter(|(job, _, _)| {
                    state
                        .budgets
                        .get(&job.check)
                        .is_some_and(|&budget| budget <= std::time::Duration::from_millis(horizon))
                })
                .flat_map(|(job, _, _)| job.needs.iter().map(String::as_str))
                .collect();
            search.improve(&mut Vec::new());
        }
        Ok(search.best)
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

    // Compare the planner with every legal assignment of ten checks. Worker
    // time includes the end of an earlier reservation only if we use it.
    #[test]
    fn two_slots_match_enumeration_with_delays_and_pinned_checks() {
        for seed in 0..32_u64 {
            let mut state = Snapshot::default();
            let mut batch = fixture();
            batch.jobs.clear();
            let delay = seed * 7;
            batch.jobs.push(Task {
                check: "busy".into(),
                needs: vec![],
                cases: vec![],
                on: Map::from([("peer".into(), 10)]),
            });
            state.running.insert("busy".into(), ("peer".into(), delay));
            for i in 0..10 {
                let name = format!("check{i}");
                let mut on = Map::from([(LOCAL.to_owned(), (seed * 13 + i * 7) % 41 + 1)]);
                if i > 0 {
                    on.insert("peer".into(), (seed * 5 + i * 17) % 43 + 1);
                }
                batch.jobs.push(Task {
                    check: name,
                    needs: vec![],
                    cases: vec![],
                    on,
                });
            }
            state.blocked.insert(("check1".into(), "peer".into()));
            state.estimates.insert(("check2".into(), "peer".into()), 2);
            batch.validate().unwrap();
            let jobs = &batch.jobs[1..];
            let optimum = (0..1_usize << jobs.len())
                .filter_map(|mask| {
                    let mut local = 0;
                    let mut other = 0;
                    for (i, job) in jobs.iter().enumerate() {
                        if mask & (1 << i) == 0 {
                            local += job.on[LOCAL];
                        } else if delay == 0 || i < 2 {
                            return None;
                        } else {
                            other += if i == 2 { 2 } else { job.on["peer"] };
                        }
                    }
                    Some(local.max(if other == 0 { 0 } else { other + delay }))
                })
                .min()
                .unwrap();
            let plan = batch.plan(&state).unwrap();
            assert_eq!(last_finish(&plan), optimum, "seed {seed}");
            let mut names = Set::new();
            let mut next = Map::from([(LOCAL, 0), ("peer", Snapshot::release(delay))]);
            for step in &plan {
                assert!(names.insert(step.check.as_str()));
                let job = jobs.iter().find(|j| j.check == step.check).unwrap();
                let key = (step.check.clone(), step.target.clone());
                assert!(!state.blocked.contains(&key));
                let cost = job.on[&step.target];
                assert_eq!(step.duration(), *state.estimates.get(&key).unwrap_or(&cost));
                let free = next.get_mut(step.target.as_str()).unwrap();
                assert!(step.start_ms >= *free);
                *free = step.finish_ms;
            }
            assert_eq!(names.len(), jobs.len());
        }
    }

    #[test]
    fn a_pair_handles_the_last_bit_and_unavailable_slots() {
        let right = [None, Some(1)];
        let both = [Some(1), Some(1)];
        assert_eq!(
            split_pair([0; 2], [right; 64].into_iter(), 65),
            Some(u64::MAX)
        );
        assert_eq!(split_pair([0; 2], [right; 65].into_iter(), 100), None);
        assert_eq!(split_pair([0; 2], [right; 64].into_iter(), 64), None);
        assert_eq!(
            split_pair([0, u64::MAX], [both; 64].into_iter(), 65),
            Some(0)
        );
        assert_eq!(split_pair([0, u64::MAX], [right].into_iter(), 65), None);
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
    fn a_slot_must_free_before_the_deadline_and_an_overrun_keeps_its_lane() {
        let b: Batch = serde_json::from_value(serde_json::json!({"jobs":[
            {"check":"hold","on":{"local":550}},
            {"check":"flex","on":{"local":100,"west":10000}},
            {"check":"child","needs":["hold"]},
            {"check":"peer","on":{"east":200}}
        ]}))
        .unwrap();
        let mut state = Snapshot::default();
        for id in ["hold", "peer"] {
            state.lanes.insert(id.into(), "shared".into());
        }
        let plan = |remaining, budget| {
            let mut s = state.clone();
            s.running.insert("hold".into(), ("local".into(), remaining));
            s.budgets
                .insert("flex".into(), std::time::Duration::from_millis(budget));
            b.plan(&s).unwrap()
        };
        let flex = |remaining, budget| {
            plan(remaining, budget)
                .into_iter()
                .find(|step| step.check == "flex")
                .unwrap()
                .target
        };
        assert_eq!(flex(550, 900), "local");
        assert_eq!(flex(550, 550), "west");
        assert_eq!(flex(550, 0), "west");
        let late = plan(0, 900);
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].check, "flex");
        assert_eq!(late[0].target, "west");
        assert_eq!(late[0].start_ms, 0);
    }

    #[test]
    fn starting_a_prerequisite_at_the_next_release_preserves_the_childs_budget() {
        let batch: Batch = serde_json::from_value(serde_json::json!({"jobs":[
            {"check":"short","on":{"local":13}},
            {"check":"long","on":{"local":62}},
            {"check":"prepare","on":{"west":28}},
            {"check":"child","needs":["prepare"],"on":{"west":48}}
        ]}))
        .unwrap();
        let mut state = Snapshot::default();
        for task in &batch.jobs {
            state
                .budgets
                .insert(task.check.clone(), std::time::Duration::from_millis(35));
            if task.check != "prepare" {
                state.lanes.insert(task.check.clone(), "shared".into());
            }
        }
        let steps = batch.plan(&state).unwrap();
        // Preparing at zero would start the child's clock 47 ms before its
        // lane becomes free. Waiting for short leaves a 34 ms wait instead.
        assert_eq!(
            steps
                .iter()
                .map(|s| (s.check.as_str(), s.start_ms))
                .collect::<Vec<_>>(),
            [("short", 0), ("long", 13), ("prepare", 13), ("child", 75)]
        );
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
        state.local.gb = 2.;
        state.local.active = vec![(Snapshot::release(0), 0.75), (20, 0.5)];
        assert_eq!(plan(&state), ("local".into(), 30));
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

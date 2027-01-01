//! Independent test inventories for a workflow matrix. No file can name a
//! command, runner label, or repository. The workflow owns those decisions.
use crate::{config, peer};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    env,
    io::{self, Read},
    process::{Command, Stdio},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    ms: Estimate,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Estimate {
    Base(u64),
    // Absolute durations by worker position. A missing duration rules out that slot.
    ByWorker(Vec<Option<u64>>),
}

impl Estimate {
    fn order(&self, count: usize) -> (usize, std::cmp::Reverse<u64>) {
        let (eligible, fastest) = match self {
            Self::Base(ms) => (count, *ms),
            Self::ByWorker(row) => (
                row.iter().flatten().count(),
                row.iter().flatten().copied().min().unwrap_or_default(),
            ),
        };
        (eligible, std::cmp::Reverse(fastest))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context: Option<String>,
    cases: Vec<Case>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workers: Option<Vec<Worker>>,
}

// Positions refer to trusted workflow slots, never machine names or commands.
#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(deny_unknown_fields)]
struct Worker {
    ready_ms: u64,
    time_percent: u64,
}

#[derive(Serialize, Clone)]
struct Part {
    shard: usize,
    revision: String,
    plan: String,
    cases: Vec<String>,
    estimated_ms: u64,
    #[serde(skip)]
    time_percent: u64,
}

impl Part {
    fn finish(&self, job: &Case) -> Option<u64> {
        Some(self.estimated_ms + self.cost(job)?)
    }

    fn cost(&self, job: &Case) -> Option<u64> {
        // With the bounds below, even a whole inventory on the slowest
        // worker fits in u64. Every eligible case costs at least one millisecond.
        match &job.ms {
            Estimate::Base(ms) => Some((ms * self.time_percent).div_ceil(100)),
            Estimate::ByWorker(row) => row[self.shard - 1],
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reports {
    work: Work,
    receipts: Vec<Receipt>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    shard: usize,
    revision: String,
    plan: String,
    cases: Vec<Test>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Test {
    id: String,
    status: String,
}

fn longest(parts: &[Part]) -> u64 {
    parts
        .iter()
        .filter(|p| !p.cases.is_empty())
        .map(|p| p.estimated_ms)
        .max()
        .unwrap_or(0)
}

// Slots are interchangeable only with equal release times and rates.
// Keep the original enumeration order and coverage for unweighted plans.
fn improve(
    remaining: &[Case],
    parts: &mut [Part],
    best: &mut Vec<Part>,
    weighted: bool,
    budget: &mut usize,
) {
    if *budget == 0 {
        return;
    }
    *budget -= 1;
    let bound = longest(best);
    let Some((job, rest)) = remaining.split_first() else {
        if (weighted || parts.iter().all(|p| !p.cases.is_empty())) && longest(parts) < bound {
            *best = parts.to_vec();
        }
        return;
    };
    // Even equal rates and release times can have different eligible cases.
    let interchangeable = remaining.iter().all(|c| matches!(c.ms, Estimate::Base(_)));
    let mut seen = BTreeSet::new();
    for i in 0..parts.len() {
        if *budget == 0 {
            break;
        }
        let cost = parts[i].estimated_ms;
        let Some(end) = parts[i].finish(job) else {
            continue;
        };
        if end >= bound || (interchangeable && !seen.insert((cost, parts[i].time_percent))) {
            continue;
        }
        parts[i].estimated_ms = end;
        parts[i].cases.push(job.id.clone());
        improve(rest, parts, best, weighted, budget);
        parts[i].cases.pop();
        parts[i].estimated_ms = cost;
    }
}

fn improve_pair(cases: &[Case], mut parts: Vec<Part>, best: &mut Vec<Part>) -> Result<()> {
    let ready = [parts[0].estimated_ms, parts[1].estimated_ms];
    let costs = cases.iter().map(|c| [parts[0].cost(c), parts[1].cost(c)]);
    if let Some(mask) = crate::plan::split_pair(ready, costs, longest(best)) {
        for (i, job) in cases.iter().enumerate() {
            let part = &mut parts[((mask >> i) & 1) as usize];
            part.estimated_ms = part.finish(job).context("ineligible worker in split")?;
            part.cases.push(job.id.clone());
        }
        *best = parts;
    }
    Ok(())
}

fn partition(mut work: Work, count: usize) -> Result<Vec<Part>> {
    ensure!((1..=256).contains(&count), "choose 1 to 256 shards");
    ensure!(
        peer::valid_revision(&work.revision),
        "use a full Git revision"
    );
    ensure!(
        work.context.as_ref().is_none_or(|s| config::name(s, 160)),
        "use a run context of up to 160 letters, digits, dots, underscores, or hyphens"
    );
    ensure!(
        (1..=4096).contains(&work.cases.len()),
        "list 1 to 4096 cases"
    );
    let weighted = work.workers.is_some();
    let mut seen = BTreeSet::new();
    let range = 1..=crate::plan::DAY_MS;
    for case in &work.cases {
        ensure!(
            config::name(&case.id, 160) && seen.insert(&case.id),
            "use distinct case names"
        );
        match &case.ms {
            Estimate::Base(ms) => {
                ensure!(range.contains(ms), "use durations from 1 to 86400000 ms")
            }
            Estimate::ByWorker(row) => ensure!(
                weighted
                    && row.len() == count
                    && row.iter().any(Option::is_some)
                    && row.iter().flatten().all(|ms| range.contains(ms)),
                "provide workers and one duration or null per slot for {}. At least one slot must take the case. Use 1 to 86400000 ms",
                case.id
            ),
        }
    }
    // Schedule scarce cases first. Scalar inventories retain their original order.
    work.cases.sort_by(|a, b| {
        a.ms.order(count)
            .cmp(&b.ms.order(count))
            .then(a.id.cmp(&b.id))
    });
    if let Some(workers) = &work.workers {
        ensure!(
            workers.len() == count,
            "provide one worker per shard position"
        );
        ensure!(
            workers.iter().all(
                |w| w.ready_ms <= crate::plan::DAY_MS && (1..=10_000).contains(&w.time_percent)
            ),
            "choose ready_ms from 0 to 86400000 and time_percent from 1 to 10000"
        );
    }
    let plan = config::digest(&("grid-matrix-1", count, &work));
    let workers = work.workers.unwrap_or_else(|| {
        vec![
            Worker {
                ready_ms: 0,
                time_percent: 100
            };
            count.min(work.cases.len())
        ]
    });
    let mut parts: Vec<_> = workers
        .into_iter()
        .enumerate()
        .map(|(i, worker)| Part {
            shard: i + 1,
            revision: work.revision.clone(),
            plan: plan.clone(),
            cases: Vec::new(),
            estimated_ms: worker.ready_ms,
            time_percent: worker.time_percent,
        })
        .collect();
    let mut best = parts.clone();
    for case in &work.cases {
        let (end, bucket) = best
            .iter_mut()
            .filter_map(|p| Some((p.finish(case)?, p)))
            .min_by_key(|(end, p)| (*end, p.cases.is_empty()))
            .context("no eligible worker")?;
        bucket.estimated_ms = end;
        bucket.cases.push(case.id.clone());
    }
    if weighted && parts.len() == 2 && work.cases.len() <= u64::BITS as usize {
        improve_pair(&work.cases, parts, &mut best)?;
    } else if work.cases.len() <= 10 {
        // Different rates remove the symmetry that bounds the original
        // search. Limit exploration deterministically on both producer and verifier.
        let mut budget = if weighted { 25_000 } else { usize::MAX };
        improve(&work.cases, &mut parts, &mut best, weighted, &mut budget);
    }
    best.retain(|p| !p.cases.is_empty());
    Ok(best)
}

fn verify(reports: Reports, count: usize) -> Result<usize> {
    let parts = partition(reports.work, count)?;
    let mut shards = BTreeSet::new();
    let mut total = 0;
    for report in reports.receipts {
        let expected = parts
            .iter()
            .find(|p| p.shard == report.shard)
            .context("unknown shard")?;
        ensure!(shards.insert(report.shard), "repeated shard");
        ensure!(
            report.plan == expected.plan && report.revision == expected.revision,
            "shard {} belongs to another plan or revision",
            report.shard
        );
        let mut pending: BTreeSet<_> = expected.cases.iter().map(String::as_str).collect();
        for case in report.cases {
            ensure!(
                case.status == "passed" && pending.remove(case.id.as_str()),
                "shard {} reported a failure, skip, duplicate, or unexpected case",
                report.shard
            );
            total += 1;
        }
        ensure!(pending.is_empty(), "shard {} omitted cases", report.shard);
    }
    ensure!(shards.len() == parts.len(), "missing shard receipts");
    Ok(total)
}

const MIB: usize = 1024 * 1024;
const INVENTORY_LIMIT: usize = 2 * MIB;
// A report includes the inventory, up to 4,096 test IDs and statuses,
// and up to 256 copies of the revision and plan digest.
const REPORT_LIMIT: usize = 4 * MIB;

fn read(limit: usize) -> Result<Vec<u8>> {
    let mut input = Vec::new();
    io::stdin().take(limit as u64 + 1).read_to_end(&mut input)?;
    ensure!(
        input.len() <= limit,
        "matrix input exceeds {} MiB",
        limit / MIB
    );
    Ok(input)
}

// The workflow supplies the command. The inventory only supplies case names.
// stdout is one receipt, so test diagnostics go to the caller's stderr.
pub fn shard(args: &[String]) -> Result<i32> {
    let [count, index, sep, command, fixed @ ..] = args else {
        bail!("use vapor-grid shard COUNT INDEX -- COMMAND [ARG...]")
    };
    ensure!(
        sep == "--" && !command.is_empty(),
        "use -- COMMAND [ARG...]"
    );
    let parts = partition(
        serde_json::from_slice(&read(INVENTORY_LIMIT)?)?,
        count.parse()?,
    )?;
    let number: usize = index.parse()?;
    let part = parts
        .into_iter()
        .find(|p| p.shard == number)
        .context("unknown shard")?;
    let root = env::current_dir()?;
    ensure!(
        peer::revision_at(&root)? == part.revision,
        "wrong shard checkout"
    );
    let mut child = Command::new(env::current_exe()?)
        .args(["run", "--", command])
        .args(fixed)
        .args(&part.cases)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let covered =
        crate::batch::stream(child.stdout.take().unwrap(), &mut io::stderr(), &part.cases);
    let status = child.wait()?;
    ensure!(status.success(), "shard {} failed ({status})", part.shard);
    ensure!(
        covered?,
        "each case must report grid-case ok ID exactly once"
    );
    ensure!(
        peer::revision_at(&root)? == part.revision,
        "shard checkout changed"
    );
    let report = Receipt {
        shard: part.shard,
        revision: part.revision,
        plan: part.plan,
        cases: part
            .cases
            .into_iter()
            .map(|id| Test {
                id,
                status: "passed".into(),
            })
            .collect(),
    };
    println!("{}", serde_json::to_string(&report)?);
    Ok(0)
}

pub fn run(count: &str, check: bool) -> Result<i32> {
    let n = count.parse::<usize>()?;
    if check {
        let input = read(REPORT_LIMIT)?;
        let reports: Reports = serde_json::from_slice(&input)?;
        if input.len() > INVENTORY_LIMIT {
            ensure!(
                serde_json::to_vec(&reports.work)?.len() <= INVENTORY_LIMIT,
                "inventory exceeds 2 MiB"
            );
        }
        let total = verify(reports, n)?;
        println!("All {total} cases passed once.");
    } else {
        let parts = partition(serde_json::from_slice(&read(INVENTORY_LIMIT)?)?, n)?;
        let matrix = serde_json::to_string(&serde_json::json!({"include":parts}))?;
        ensure!(
            matrix.len() <= 480 * 1024,
            "matrix too large for a GitHub Actions job output"
        );
        println!("{matrix}");
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_inventories_keep_their_plan_and_assignment() {
        let work: Work = serde_json::from_value(serde_json::json!({
            "revision":"1".repeat(40), "context":"example", "cases":[
                {"id":"a","ms":1000},{"id":"b","ms":250},{"id":"c","ms":300}
            ]
        }))
        .unwrap();
        let parts = partition(work, 2).unwrap();
        assert_eq!(
            parts[0].plan,
            "7de6de0401ea461a384ef283c88f2f50c1d98722464319288ab6e5f2b2334d58"
        );
        assert_eq!(parts[0].cases, ["a"]);
        assert_eq!(parts[1].cases, ["c", "b"]);
    }

    #[test]
    fn two_slots_can_improve_a_larger_inventory_without_delaying_a_worker() {
        let cases = [8, 8, 7, 7, 6, 6, 5, 5, 4, 4, 4]
            .into_iter()
            .enumerate()
            .map(|(i, ms)| serde_json::json!({"id":i.to_string(),"ms":ms}))
            .collect::<Vec<_>>();
        let mut work = serde_json::json!({
            "revision":"1".repeat(40),
            "workers":[{"ready_ms":0,"time_percent":100},{"ready_ms":0,"time_percent":100}],
            "cases":cases
        });
        let split = |v| partition(serde_json::from_value(v).unwrap(), 2).unwrap();
        let parts = split(work.clone());
        assert_eq!(longest(&parts), 32);
        assert_eq!(parts.iter().map(|p| p.cases.len()).sum::<usize>(), 11);
        // A plan without workers keeps the original split for older verifiers.
        work.as_object_mut().unwrap().remove("workers");
        assert_eq!(longest(&split(work)), 34);
    }

    #[test]
    fn equal_speeds_do_not_make_workers_interchangeable() {
        let inventory = serde_json::json!({
            "revision":"1".repeat(40),
            "workers":vec![serde_json::json!({"ready_ms":0,"time_percent":100});3],
            "cases":[{"id":"a","ms":[3,3,null]},
                     {"id":"b","ms":[2,null,2]},
                     {"id":"c","ms":[2,null,2]}]
        });
        let parts = partition(serde_json::from_value(inventory).unwrap(), 3).unwrap();
        // Putting a on slot 1 leaves both other cases on slot 3 for a total of 4 ms.
        assert_eq!(longest(&parts), 3);
        assert_eq!(parts[1].shard, 2);
        assert_eq!(parts[1].cases, ["a"]);
    }

    #[test]
    fn different_release_times_rates_and_eligibility_match_enumeration() {
        for seed in 0..220_usize {
            let count = 1 + seed % 3;
            let n = 1 + (seed * 17 % 7);
            let workers: Vec<_> = (0..count)
                .map(|i| Worker {
                    ready_ms: ((13 * seed + 43 * i) % 100) as u64,
                    time_percent: (20 + ((7 * seed + 19 * i) % 210)) as u64,
                })
                .collect();
            let cases: Vec<_> = (0..n)
                .map(|i| Case {
                    id: i.to_string(),
                    ms: if seed < 100 || i % 3 == 1 {
                        Estimate::Base((1 + (seed * 3 + i * 17) % 37) as u64)
                    } else {
                        Estimate::ByWorker(
                            (0..count)
                                .map(|slot| {
                                    let draw = 31 * seed + 7 * i + 13 * slot;
                                    (slot == (seed + i) % count || draw % 5 < 3)
                                        .then_some((1 + draw % 47) as u64)
                                })
                                .collect(),
                        )
                    },
                })
                .collect();
            // Encode every assignment as n base-count digits. An idle worker
            // has no effect, even when it would join the run much later.
            let expected = (0..count.pow(n as u32))
                .filter_map(|mut index| {
                    let mut ends = [0_u64; 3];
                    for case in &cases {
                        let i = index % count;
                        index /= count;
                        let w = workers[i];
                        let cost = match &case.ms {
                            Estimate::Base(ms) => (ms * w.time_percent).div_ceil(100),
                            Estimate::ByWorker(row) => row[i]?,
                        };
                        ends[i] = ends[i].max(w.ready_ms) + cost;
                    }
                    ends.into_iter().max()
                })
                .min()
                .unwrap();
            let parts = partition(
                Work {
                    revision: "a".repeat(40),
                    context: None,
                    cases,
                    workers: Some(workers),
                },
                count,
            )
            .unwrap();
            assert_eq!(longest(&parts), expected, "seed {seed}");
            assert_eq!(
                parts
                    .iter()
                    .flat_map(|p| &p.cases)
                    .collect::<BTreeSet<_>>()
                    .len(),
                n
            );
            assert!(parts.iter().all(|p| !p.cases.is_empty()));
        }
    }

    #[test]
    fn small_splits_match_enumeration_and_cover_every_case_once() {
        fn optimum(times: &[u64], loads: &mut [u64]) -> u64 {
            let Some((cost, rest)) = times.split_first() else {
                return *loads.iter().max().unwrap();
            };
            let mut best = u64::MAX;
            for slot in 0..loads.len() {
                loads[slot] += cost;
                best = best.min(optimum(rest, loads));
                loads[slot] -= cost;
            }
            best
        }
        for seed in 0..64 {
            let n = 1 + seed % 8;
            let slots = 1 + seed % 3;
            let durations: Vec<_> = (1..=n)
                .map(|i| (i * i * 31 + seed * 7 + i * seed) as u64 % 19 + 1)
                .collect();
            let work = Work {
                revision: "b".repeat(40),
                context: None,
                workers: None,
                cases: durations
                    .iter()
                    .enumerate()
                    .map(|(i, &ms)| Case {
                        id: i.to_string(),
                        ms: Estimate::Base(ms),
                    })
                    .collect(),
            };
            let parts = partition(work, slots).unwrap();
            assert_eq!(longest(&parts), optimum(&durations, &mut vec![0; slots]));
            assert_eq!(parts.len(), slots.min(n));
            assert!(parts.iter().all(|p| !p.cases.is_empty()));
            assert_eq!(
                parts
                    .iter()
                    .flat_map(|p| &p.cases)
                    .collect::<BTreeSet<_>>()
                    .len(),
                n
            );
        }
    }
}

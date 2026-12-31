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
    ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context: Option<String>,
    cases: Vec<Case>,
}

#[derive(Serialize, Clone)]
struct Part {
    shard: usize,
    revision: String,
    plan: String,
    cases: Vec<String>,
    estimated_ms: u64,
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
    parts.iter().map(|p| p.estimated_ms).max().unwrap_or(0)
}

// For small inventories search all distinct load partitions that can beat
// the greedy result. Jobs in equal-load bins can be exchanged.
fn improve(remaining: &[Case], parts: &mut [Part], best: &mut Vec<Part>) {
    let Some((job, rest)) = remaining.split_first() else {
        if parts.iter().all(|p| !p.cases.is_empty()) && longest(parts) < longest(best) {
            *best = parts.to_vec();
        }
        return;
    };
    let mut seen = BTreeSet::new();
    for i in 0..parts.len() {
        let cost = parts[i].estimated_ms;
        if cost + job.ms >= longest(best) || !seen.insert(cost) {
            continue;
        }
        parts[i].estimated_ms += job.ms;
        parts[i].cases.push(job.id.clone());
        improve(rest, parts, best);
        parts[i].cases.pop();
        parts[i].estimated_ms = cost;
    }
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
    let mut seen = BTreeSet::new();
    for case in &work.cases {
        ensure!(
            config::name(&case.id, 160)
                && seen.insert(&case.id)
                && (1..=86_400_000).contains(&case.ms),
            "use distinct case names and durations from 1 to 86400000 ms"
        );
    }
    work.cases
        .sort_by(|a, b| b.ms.cmp(&a.ms).then(a.id.cmp(&b.id)));
    let n = count.min(work.cases.len());
    let plan = config::digest(&("grid-matrix-1", count, &work));
    let mut parts: Vec<_> = (1..=n)
        .map(|shard| Part {
            shard,
            revision: work.revision.clone(),
            plan: plan.clone(),
            cases: Vec::new(),
            estimated_ms: 0,
        })
        .collect();
    let mut best = parts.clone();
    for case in &work.cases {
        let bucket = best.iter_mut().min_by_key(|p| p.estimated_ms).unwrap();
        bucket.estimated_ms += case.ms;
        bucket.cases.push(case.id.clone());
    }
    if work.cases.len() <= 10 {
        improve(&work.cases, &mut parts, &mut best);
    }
    Ok(best)
}

fn verify(reports: Reports, count: usize) -> Result<usize> {
    let parts = partition(reports.work, count)?;
    let mut shards = BTreeSet::new();
    let mut total = 0;
    for report in reports.receipts {
        ensure!(
            report.shard > 0 && report.shard <= parts.len() && shards.insert(report.shard),
            "unknown or repeated shard"
        );
        let expected = &parts[report.shard - 1];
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

fn read() -> Result<Vec<u8>> {
    let mut input = Vec::new();
    const MAX: u64 = 2 * 1024 * 1024;
    io::stdin().take(MAX + 1).read_to_end(&mut input)?;
    ensure!(input.len() as u64 <= MAX, "matrix input exceeds 2 MiB");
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
    let parts = partition(serde_json::from_slice(&read()?)?, count.parse()?)?;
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
    let input = read()?;
    if check {
        let total = verify(serde_json::from_slice(&input)?, n)?;
        println!("All {total} cases passed once.");
    } else {
        let parts = partition(serde_json::from_slice(&input)?, n)?;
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
                cases: durations
                    .iter()
                    .enumerate()
                    .map(|(i, &ms)| Case {
                        id: i.to_string(),
                        ms,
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

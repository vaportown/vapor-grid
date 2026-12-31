use crate::queue::Job;
use std::{
    env, fs,
    path::{Path, PathBuf},
};
fn opt<'a>(args: &'a [String], names: &[&str]) -> Option<&'a str> {
    for (i, arg) in args.iter().enumerate() {
        for name in names {
            if arg == name {
                return args.get(i + 1).map(String::as_str);
            }
            if let Some(value) = arg.strip_prefix(name) {
                if name.starts_with("--") && value.starts_with('=') {
                    return Some(&value[1..]);
                }
                if *name == "-j" && value.trim_start_matches('=').parse::<i32>().is_ok() {
                    return Some(value.trim_start_matches('='));
                }
            }
        }
    }
    None
}

fn root(start: &Path) -> &Path {
    let mut closest = None;
    for base in start.ancestors() {
        if let Ok(file) = fs::read_to_string(base.join("Cargo.toml")) {
            closest.get_or_insert(base);
            if file
                .lines()
                .any(|s| s.trim_start().starts_with("[workspace"))
            {
                return base;
            }
        }
    }
    closest.unwrap_or(start)
}
fn cargo_target(args: &[String], dir: &Path, base: &Path) -> Option<PathBuf> {
    if let Some(p) = opt(args, &["--target-dir"]) {
        return Some(dir.join(p));
    }
    if opt(args, &["--config"]).is_some() {
        return None;
    }
    for key in ["CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR"] {
        if let Some(value) = env::var_os(key).filter(|s| !s.is_empty()) {
            return Some(dir.join(value));
        }
    }
    for parent in dir.ancestors() {
        let folder = parent.join(".cargo");
        let mut path = folder.join("config");
        if !path.exists() {
            path = folder.join("config.toml")
        }
        if !path.exists() {
            continue;
        }
        if path.is_symlink() || folder.is_symlink() || !path.is_file() {
            return None;
        }
        let config: toml::Table = fs::read_to_string(path).ok()?.parse().ok()?;
        if config.contains_key("include") {
            return None;
        }
        if let Some(target) = config.get("build").and_then(|b| b.get("target-dir")) {
            return Some(parent.join(target.as_str().filter(|s| !s.is_empty())?));
        }
    }
    Some(base.join("target"))
}

fn path(dir: PathBuf) -> String {
    // Resolve the longest prefix even before a build creates its target.
    let mut path = dir.clone();
    let mut rest = Vec::new();
    while !path.exists() {
        let Some(part) = path.file_name() else { break };
        rest.push(part.to_owned());
        path.pop();
    }
    let mut full = path.canonicalize().unwrap_or(path);
    full.extend(rest.into_iter().rev());
    full.to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_owned()
}

// cargo run starts forwarding at its first positional argument, even
// without --. A test filter does not end Cargo options.
fn cargo_args(args: &[String]) -> (Option<&str>, Vec<String>) {
    let mut action = None;
    let mut options = Vec::new();
    let mut words = args.iter().map(String::as_str);
    while let Some(word) = words.next() {
        if matches!(
            word,
            "--config"
                | "--color"
                | "--manifest-path"
                | "--message-format"
                | "--package"
                | "--bin"
                | "--example"
                | "--features"
                | "--jobs"
                | "--profile"
                | "--target"
                | "--target-dir"
        ) {
            options.extend([word.to_owned(), words.next().unwrap_or_default().to_owned()]);
        } else if word.starts_with("--") {
            options.push(word.to_owned());
        } else if let Some(flags) = word.strip_prefix('-').filter(|s| !s.is_empty()) {
            // Stop at the first switch that takes a value. In -qFr, r is a feature.
            let mut group = flags.chars();
            while let Some(flag) = group.next() {
                match flag {
                    'r' => options.push("--release".to_owned()),
                    'C' | 'Z' | 'm' | 'p' | 'F' | 'j' => {
                        let value = match group.as_str() {
                            "" => words.next().unwrap_or_default(),
                            tail => tail.strip_prefix('=').unwrap_or(tail),
                        };
                        let name = if flag == 'm' {
                            "--manifest-path".into()
                        } else {
                            format!("-{flag}")
                        };
                        options.extend([name, value.to_owned()]);
                        break;
                    }
                    'q' | 'v' | 'n' => (),
                    _ => break,
                }
            }
        } else if action.is_none() {
            if !word.starts_with('+') {
                action = Some(word);
            }
        } else if matches!(action, Some("run" | "r")) {
            break;
        }
    }
    (action, options)
}

pub fn describe(cmd: &[String], mem: Option<f64>, lane: Option<String>) -> anyhow::Result<Job> {
    Ok(describe_at(cmd, mem, lane, &env::current_dir()?))
}

pub fn describe_at(cmd: &[String], mem: Option<f64>, lane: Option<String>, cwd: &Path) -> Job {
    let tool = Path::new(&cmd[0])
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    #[cfg(windows)]
    let tool = tool.to_lowercase().trim_end_matches(".exe").to_owned();
    let args = cmd[1..].split(|s| s == "--").next().unwrap();
    let cargo;
    let (action, args) = if tool == "cargo" {
        cargo = cargo_args(args);
        (cargo.0, cargo.1.as_slice())
    } else {
        (None, args)
    };
    let mut key = lane.map(|id| format!("lane:{id}"));
    let cpu = std::thread::available_parallelism().map_or(1, |n| n.get()) as i64;
    let mut jobs = opt(args, &["--jobs", "-j"])
        .and_then(|v| v.parse::<i64>().ok())
        .or_else(|| {
            if tool == "cargo" {
                env::var("CARGO_BUILD_JOBS").ok()?.parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(cpu);
    if jobs <= 0 {
        jobs = (cpu + jobs).max(1)
    }
    let cost = (1.5 + 0.75 * jobs as f64).min(6.);
    let estimate = match tool.as_ref() {
        "cargo" => {
            if key.is_none() && action != Some("install") {
                let start = cwd.join(opt(args, &["-C"]).unwrap_or("."));
                let manifest = opt(args, &["--manifest-path"]).map(|p| start.join(p));
                let base = root(manifest.as_deref().and_then(Path::parent).unwrap_or(&start));
                if let Some(target) = cargo_target(args, &start, base) {
                    let profile = match opt(args, &["--profile"]) {
                        Some("test" | "debug") => "dev",
                        Some("bench") => "release",
                        Some(s) => s,
                        None if action == Some("bench")
                            || args.iter().any(|s| s == "--release") =>
                        {
                            "release"
                        }
                        None if action == Some("clean") => "*",
                        None => "dev",
                    };
                    key = Some(format!("cargo:{}:{profile}", path(target)));
                } else {
                    eprintln!("vapor-grid: use --lane NAME for a custom Cargo target")
                }
            }
            if matches!(action, Some("check" | "c" | "clippy")) {
                cost * 0.6
            } else {
                cost
            }
        }
        "swift" => {
            let start = cwd.join(opt(args, &["--package-path"]).unwrap_or("."));
            let base = start
                .ancestors()
                .find(|d| d.join("Package.swift").is_file())
                .unwrap_or(&start);
            let target = opt(args, &["--scratch-path", "--build-path"])
                .map_or_else(|| base.join(".build"), |p| cwd.join(p));
            key.get_or_insert_with(|| format!("swift:{}", path(target)));
            cost
        }
        "xcodebuild" => {
            let target = cwd.join(opt(args, &["-derivedDataPath"]).unwrap_or("."));
            key.get_or_insert_with(|| format!("xcodebuild:{}", path(target)));
            6.
        }
        _ => 2.,
    };
    Job::new(
        mem.unwrap_or((estimate * 10.).round_ties_even() / 10.),
        key,
        format!("{tool} in {}", cwd.display()),
    )
}

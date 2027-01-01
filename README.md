# Vapor Grid

Queue commands across terminals on macOS, Linux, and Windows. When two jobs use the same lane, the second waits for the first to finish. In a Node project with a test script, try this in two terminals.

```sh
vapor-grid run --lane web -- npm test
```

## Install Grid

Grid is a Rust executable. It runs without a service, Python, or a Vapor login. Check for `vapor-grid --version` first. If you use [Vapor](https://vapor.town/docs#install) on macOS or Linux, `vapor grid` calls the same executable on your path. On Windows, use `vapor-grid` in PowerShell.

### macOS and Linux

With [Homebrew](https://brew.sh), run this in a terminal.

```sh
brew install vaportown/tap/vapor-grid &&
  vapor-grid hosts
```

Without Homebrew, use the [installer](install.sh) as a regular user. It checks the download against the release’s SHA-256 manifest. It keeps an installed copy and leaves your shell profile alone.

```sh
curl -fsSL https://github.com/vaportown/vapor-grid/releases/latest/download/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
vapor-grid hosts
```

### Windows x64

Review the [PowerShell installer](install.ps1) or download the [executable and checksums](https://github.com/vaportown/vapor-grid/releases/latest).

```powershell
irm https://github.com/vaportown/vapor-grid/releases/latest/download/install.ps1 | iex
vapor-grid hosts
```

Both scripts install in `.local/bin` under your home folder. Add that directory to your user path for new terminals. A fresh install lists your computer and says `Remote checks are off.` The [release files](https://github.com/vaportown/vapor-grid/releases/latest) cover x86-64 and Arm64 Linux, Intel and Apple silicon Macs, and x64 Windows.

If you installed Grid with uv, run `uv tool uninstall vapor-grid` before switching. For Homebrew, use `brew upgrade vaportown/tap/vapor-grid`. Keep your saved checks and queue. [Mac source transfers](#send-a-cargo-or-swift-source-copy-between-macs) use the optional Python tools.

## Ask your agent

```text
Set up Vapor Grid for local commands. Check vapor-grid --version and follow https://vapor.town/grid#install for my OS. Ask before installing or replacing anything. Run vapor-grid hosts and show the result. Leave SSH, remote computers, and shell profiles alone.
```

[Connect a server](#use-a-linux-server-or-vps) · [Setup and troubleshooting](https://vapor.town/docs/grid)

## Share a queue

Use any executable after `--`. With Node installed, run the first command in one terminal and the second in another. Both use the same lane. The second prints `ready` after the first exits.

```sh
vapor-grid run --lane demo -- node -e "setTimeout(() => {}, 15000)"
```

```sh
vapor-grid run --lane demo -- node -e "console.log('ready')"
```

Use `vapor-grid jobs` in a third terminal to see which process is waiting. Press Ctrl+C in the waiting terminal to cancel that request. Run the second command again after the first one exits.

Grid estimates how much memory Cargo and Swift need from their job counts. It reserves 6 GB for `xcodebuild` and 2 GB for other commands by default. Use `--mem 6` before the separator to reserve 6 GB instead. This estimate controls admission. The operating system controls memory use.

By default, builds that share a Cargo target and profile or Swift scratch folder take turns. Grid looks for `--target-dir`, `CARGO_TARGET_DIR`, `CARGO_BUILD_TARGET_DIR`, and `build.target-dir` in local Cargo configuration, starting where you invoke Cargo. Use a named lane for shared outputs set by `--config`, included files, or a separate Cargo home. A named lane replaces that grouping. Use the same lane for commands that share outputs. A single oversized job can run alone if the computer has capacity.

On macOS, if you [installed the Mac wrappers](#install-the-mac-wrappers), put the optional wrappers first on your path for automatic queueing in the current shell. The Homebrew formula leaves your build commands alone.

```sh
export PATH="$HOME/.local/share/vapor-grid/shims:$PATH"
```

These wrappers cover common build actions in Cargo, Swift, `swiftc`, `xcodebuild`, and `xcrun`. Help and version requests pass through. Open a fresh shell without the export to stop wrapping commands. Avoid stacking multiple queue wrappers for the same tool.

## Save a command

In a project with a test script, save the command once. Run it by name from any folder.

```sh
vapor-grid save web -- npm test
vapor-grid check
vapor-grid check web
```

The default lane is the check name. The default estimate is 2 GB. Add `--mem 1` or `--lane shared` before `--` to change either. Grid stores arguments in `~/.config/vapor-grid/checks.json` outside your checkout. Repeating a setup command keeps the same entry. To change or remove a name, edit the file. Keep it writable only by you.

## Distribute a batch

Use the native Grid executable to start independent checks together. In a clean Grid checkout with Homebrew or downloaded Grid on your path, save these three commands.

```sh
vapor-grid save portable -- python3 -ISB -m unittest discover -p test_portable.py
vapor-grid save rust --mem 4 -- cargo test --locked
vapor-grid save lint --mem 4 -- cargo clippy --locked --all-targets -- -D warnings
```

Add a batch to `~/.config/vapor-grid/batches.json`. Keep this file and the config folder writable only by you. Each check must have the same Git root. Each number in `on` estimates milliseconds from starting that placement to getting its result.

```json
{
  "review": {
    "slots": {"local": 2},
    "jobs": [
      {"check": "portable", "on": {"local": 12000}},
      {"check": "rust", "on": {"local": 8000}},
      {"check": "lint", "needs": ["rust"], "on": {"local": 5000}}
    ]
  }
}
```

```sh
vapor-grid plan
vapor-grid plan review
vapor-grid batch review
vapor-grid history review
```

The preview reads the queue and local capacity without contacting a peer or GitHub. It shows the steps Grid can place and the destinations it has ruled out. Two local slots let the portable suite overlap Cargo. Named checks keep their lane and any Cargo, Swift, or Xcode output reservation Grid can identify. Use the same lane for scripts that write the same files. Prerequisites enforce ordering only. Grid does not transfer build products.

To offer the portable suite to a [prepared server](#use-a-linux-server-or-vps), approve the same name and exact command there with `vapor-grid allow`. Use native Grid 2026.12.31 or later on both computers. Change that check’s `on` to `{"local": 12000, "builder": 9000}`. Each key other than `local` authorizes the SSH alias for that check. The receiver checks the approved arguments and clean Git revision before launch and again after a successful command. Use `VAPOR_GRID_LOCAL=1` to prevent SSH and Actions access.

Grid compares predicted finish times, including prerequisites, busy slots, and lanes. It plans again when a check finishes or a destination declines. With Grid 2027.1.1+1 or later, a check that can run on either host may go to the slower one to leave room for a local build. For two hosts with one slot each, Grid compares splits for up to 64 independent checks. It limits the search and keeps the earlier plan if it cannot find a faster complete assignment. A check can wait for another check in the batch to free a slot when that predicts an earlier finish than a handoff. Each launch must pass the live queue checks.

The starting estimates give way to the median of up to nine successful timings from the past week once a placement has three samples. The private history keeps up to 1,024 measurements without command output. A failed check stops new launches. Exit 75 means work could not start in time or a watched run is pending. Exit 255 calls for inspecting the original job before retrying.

To let two terminals wait on the same live batch, add `"share": true` and a versioned `"environment": "toolchain-7"` to the batch. Use this only for repeatable checks whose inputs are fixed by the checkout, command, and declared environment. Update the name when dependencies or remote tools change. Grid compares the approved batch, revision, direct executables, and restricted environment. Followers get the exit status. Only the leader streams output. A later invocation runs again. Leave sharing off for independent verification gates.

## Split tests across CI runners

In this checkout, build Grid and preview the two partitions used by the [Linux CI jobs](.github/workflows/ci.yml).

```sh
cargo build --locked
grid="$PWD/target/debug/vapor-grid"
work=$(python3 -ISB tests/topology.py inventory)
printf '%s\n' "$work" | "$grid" matrix 2
```

The input has a full Git `revision`, an optional `context` such as `linux-123-1` for the platform, run, and attempt, and a `cases` array of objects such as `{"id":"graph-0","ms":40}`. Use unique case names and positive durations. `matrix` returns a GitHub Actions `include` list with up to 256 shards. Grid places cases with the fewest eligible workers first, then longer cases. It searches for a shorter split for inventories with up to ten cases.

If workers start at different times or run at different speeds, add a `workers` array to the inventory. With Grid 2027.1.1 or later, this input gives the second worker a six-second startup delay. It takes half the reference time for each case.

```sh
printf '%s\n' '{
  "revision":"1111111111111111111111111111111111111111",
  "workers":[{"ready_ms":0,"time_percent":100},{"ready_ms":6000,"time_percent":50}],
  "cases":[{"id":"parser","ms":10000},{"id":"renderer","ms":8000}]
}' | vapor-grid matrix 2
```

The first worker takes `parser` and the second takes `renderer`. Both finish at an estimated 10 seconds. With a 20-second startup delay the first worker takes both cases. Include one entry per requested position. `ready_ms` ranges from 0 to 86,400,000. `time_percent` ranges from 1 to 10,000 and scales a single duration, rounded up to a whole millisecond. For two specified workers, Grid compares alternative splits of up to 64 cases. It keeps the initial split if it reaches the search limit.

If some tests need a specific platform, use Grid 2027.1.1+2 or later on every runner. Give `ms` one entry per worker, in the order listed in `workers`. A number is the duration on that worker in milliseconds, including its speed. Use `null` to rule out a position. Every case needs at least one eligible worker.

```sh
printf '%s\n' '{
  "revision":"1111111111111111111111111111111111111111",
  "workers":[{"ready_ms":0,"time_percent":100},{"ready_ms":5000,"time_percent":50}],
  "cases":[{"id":"desktop","ms":[8000,null]},{"id":"linux","ms":[null,9000]},
           {"id":"codec","ms":[300000,1000]},{"id":"lint","ms":6000}]
}' | vapor-grid matrix 2
```

Assign position 1 to a desktop runner and position 2 to Linux in your workflow. The desktop runner takes `desktop` and `lint` for an estimated 14 seconds. Linux takes `linux` and `codec` for 15 seconds including startup. Only the single number for `lint` uses `time_percent`. Changing `linux` to `[null,null]` makes Grid reject the inventory before starting any test.

Keep the inventory within 2 MiB. With Grid 2027.1.1+2 or later, `verify` accepts up to 4 MiB for the inventory and all receipts together. Use compact JSON for large inputs.

Run only the positions listed in `include`, using each entry’s original `shard` number. Positions start at 1. A late worker can get no cases, leaving a gap in the numbers. Keep the original inventory, worker order, and requested count for `shard` and `verify`. Assign each position to a trusted runner in the workflow.

Run each shard in a clean checkout. This example sends the first partition’s case names to a test driver as separate arguments.

```sh
printf '%s\n' "$work" | "$grid" shard 2 1 -- python3 -ISB tests/topology.py "$grid"
```

The driver prints `grid-case ok ID` after each passing case and exits successfully only if its tests pass. Grid sends test diagnostics to stderr and writes one JSON receipt on stdout. Keep generated files outside the checkout. Pass the trusted inventory and all receipts as `{"work": ..., "receipts": [...]}` to `vapor-grid verify 2` on stdin. It rejects missing, repeated, skipped, misplaced, or failed cases, a different plan, and a different revision. Receipts check coverage. The workflow remains responsible for the runner, test driver, and artifact provenance.

### Give the next shard to a free worker

When one worker slows down, let the others take shards it hasn’t started. The [dispatch example](examples/dispatch.py) uses two local workers for eight shards of the 24 test cases from `tests/topology.py`. Run it from a clean source checkout with Python 3.11 or later and native Grid 2027.1.1+2 or later.

```sh
grid="$PWD/target/debug/vapor-grid"
work=$(python3 -ISB tests/topology.py inventory)
printf '%s\n' "$work" | "$grid" matrix 8
printf '%s\n' "$work" | python3 -ISB examples/dispatch.py "$grid" 2 8 -- \
  python3 -ISB tests/topology.py "$grid" | "$grid" verify 8
```

Expect `All 24 cases passed once.` Grid keeps the eight shards fixed and assigns one at a time to each worker. As a worker finishes, a second matrix places the remaining shards using the measured times. A worker can decline before joining. Losing a reply after assignment stops the run without repeating that shard.

To connect other computers, supply a trusted `Worker` adapter for each slot in Python. The adapter prepares the same clean revision, runs `shard` with the given number, and returns its receipt. If the machine gets busy, the worker’s optional `available()` callback can return `False` after a result to release that slot. For short checks, starting extra processes can cost more than the time saved.

By default, a worker can run every case. To restrict it, set `case_ms` on that worker to a Python dictionary with an entry for every case. For example, `{"desktop": None, "linux": 9000, "codec": 1000}` lets a Linux worker take the last two tests at the stated times in milliseconds. A shard containing `desktop` needs a different worker. The adapter must enforce the same restrictions.

If a shard combines tests that no one worker can run together, dispatch stops before connecting. For up to 64 cases, you can request one shard per case. For a larger inventory such as 96 cases, group cases by the workers that can run them. This Python example starts with eight shards and allows up to 16. Prepare the schedule before connecting your adapters.

```python
from examples.dispatch import Schedule, Worker, grid_json

def execute(k):
    return grid_json(grid, ["shard", str(plan.count), str(k), "--", *driver], plan.work)

workers = [Worker(lambda serve: serve(execute), case_ms=row) for row in timings]
plan = Schedule(grid, work, 8, workers, group_by_support=True, max_shards=16)
report = plan.run()
```

This example uses one local slot per timing dictionary and a shared test command in `driver`. Supply an inventory without `workers`. Give each adapter the same `plan.count` and `plan.work` for `shard`. The schedule verifies the receipts against that inventory. Each inventory Grid builds must fit within 2 MiB, including the timing rows. Reduce the number of shards, workers, or cases if a matrix exceeds the limit.

Two workers can run the same cases at different speeds. Suppose the first takes 5 ms each for `a` and `b` and 500 ms each for `c` and `d`. The second has the opposite times. With two shards, equal inventory durations, and no startup cost, `group_by_support=True` can group `a` with `b` and `c` with `d`. Both workers stay eligible for both shards.

Use `max_shards` to let Grid try extra groups before workers connect. Suppose only the first worker can run one more case. With two shards, that case gets one and the four shared cases get the other. With a limit of three, Grid can give each fast pair a shard and keep both workers eligible for either pair. The limit adds no workers. Choose a limit from the starting count through 64, or omit it for a fixed count.

When shard positions permit, the example compares this split with grouping by eligibility alone. It uses the new split only if the estimated saving exceeds the largest sum of `ready_ms` and `overhead_ms` among the workers it expects to use. The extra matrix calls take time. For short tests or uncertain estimates, compare a run with the option off.

If there are more groups than shards, Grid combines cases that share an eligible worker. It uses spare shard positions to separate the cases another worker can take. Both parts can run on the original worker. This gives Grid more options when a worker declines. If a worker takes longer than its estimate, the split can also delay the last result.

Shard membership stays fixed during the run. If the last eligible worker for a pending shard leaves, the run fails. Use the fixed matrix above when a workflow assigns positions by platform.

## Join a GitHub Actions run

With the [GitHub CLI](https://cli.github.com/manual/gh_api) on your path, select a push run for the clean checkout and name the jobs to require.

```sh
vapor-grid actions OWNER/REPO ci.yml RUN_ID ATTEMPT "Linux tests"
```

Grid reads GitHub.com with the CLI’s access. It checks the Git origin, repository, workflow, push revision, [current attempt](https://docs.github.com/en/rest/actions/workflow-runs), and [job results](https://docs.github.com/en/rest/actions/workflow-jobs). Omit the names to require every job. The workflow must succeed and each selected job must pass exactly once. A pull request may test a merge commit, so this command accepts push runs only.

To let the `review` batch join an active push, add this field to that batch.

```json
{
  "actions": {
    "repo": "vaportown/vapor-grid",
    "workflow": "ci.yml",
    "checks": {"portable": ["Queue and check handoff on ubuntu-24.04"]}
  }
}
```

Map only independent checks that the named jobs cover. Checks with prerequisites, dependents, or individual case reports run separately. By default, Grid joins a single matching active run. It checks the run’s identity again after local work and never treats a previous completion as a fresh batch. Without a match it can run the saved checks. Grid never uploads a checkout, dispatches a workflow, or registers a runner through this interface.

With native Grid 2027.1.1 or later, add `"workflow_ms": 140000` inside `actions` to compare the time to finish the whole batch. Use the duration of the full workflow in milliseconds, from 1 to 86,400,000. The portable check above takes an estimated 12 seconds. If the other checks take 13 seconds together, a new 140-second workflow would delay the result. With 8 seconds left on the run, Grid can wait for the next poll while those other checks run.

`vapor-grid plan review` shows the comparison at the start of a hypothetical run, without contacting GitHub. A missing finish time (`null`) means the queue cannot place every check. `vapor-grid batch review` uses the active attempt’s age and prints its decision on stderr. Grid prefers a tie on Actions and skips a wait beyond the configured limit or 15 minutes, whichever is shorter.

With native Grid 2027.1.1+4 or later, you can start with three to nine measured workflow durations. Use one per successful attempt, in milliseconds. For example, set `"workflow_ms": [90000, 95000, 100000, 102000, 133000, 138000, 142000]`. At the start, the median is 102 seconds. At 130 seconds, three samples lasted longer. Their median is 138 seconds, so Grid estimates 8 more seconds and allows 10 for the next poll at the usual interval.

After Grid observes three successful attempts for the same batch configuration in the past week, it replaces the configured estimate or list with up to nine recent durations. Each attempt counts once. Grid uses the longer samples when at least three exceed the current age. Otherwise it uses the whole set. For an even count, it takes the higher of the two middle values. If the start time is missing or the run has reached the resulting estimate, Grid budgets the full estimate.

Native Grid 2027.1.1+5 includes the next status read in this decision. Suppose the workflow needs another minute and direct checks take 150 seconds. With a ten-second interval, Grid joins the run. If [GitHub’s response headers](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#checking-the-status-of-your-rate-limit) show 30 reads left for the next hour, Grid budgets three to open the observer and seven to verify the result. That leaves 20 status reads, one every 180 seconds. Grid chooses the direct checks.

The comparison shows the interval as `poll_ms`. The offline plan assumes ten seconds. While waiting, Grid adjusts the interval after each pending response and can check once at the wait limit. If there are too few reads to continue polling, `vapor-grid actions` exits with status 75. Other clients share the allowance.

Use each repository’s own workflow and [eligible standard runners](https://docs.github.com/en/billing/concepts/product-billing/github-actions) for its software. A provider such as Cloudflare can supply Linux runners through an approved workflow. The provider controls admission and billing. A runner label gives no cost guarantee.

## Use a Linux server or VPS

Use a server you trust and a dedicated account without root privileges. A check runs with that account’s access to files and tools. Grid uses SSH and needs no other listening port, cloud API, or daemon. For a one-off command without a queue, use `ssh builder hostname`.

1. Create an [OpenSSH alias](https://man.openbsd.org/ssh_config.5#Host) called `builder`. Set its host, user, and key on your computer. Verify the server key independently on first login. Test `ssh -o BatchMode=yes builder hostname`. The server needs a POSIX shell, curl, SHA-256 tools, Git, and your project’s dependencies.
2. From your computer, install the Linux executable over SSH. Setup checks the release checksum. It leaves accounts, SSH settings, repositories, and project tools alone.

```sh
vapor-grid setup builder
```

3. On the server, prepare a dedicated checkout of the project. In its Git root, approve a command by name. For a small test that fits in 1 GB, run this as the dedicated user.

```sh
~/.local/bin/vapor-grid allow web --mem 1 -- npm test
```

4. On your computer, in the matching Git root, connect the name and run the first check. `connect` verifies approval and capacity without running the test. `--remote` requires that host even when this computer is idle. If the host refuses, the command exits without a local retry.

```sh
vapor-grid connect builder web -- npm test
vapor-grid check --remote web
```

Both Git roots need the same commit and no reported changes or untracked files. Update each checkout yourself. Grid sends the name and commit. Each side supplies its own folder, command, environment, and dependencies. Ignored files and tool versions can differ. Output and the exit code come back. Files stay on the computer that ran the check.

Use `vapor-grid check web` for local preference. When your lane is free but your computer lacks capacity, Grid can ask the other host to run the check. A busy lane waits. Use `VAPOR_GRID_LOCAL=1` to disable SSH. For a separate OpenSSH configuration, set `VAPOR_GRID_SSH_CONFIG` to its absolute path. On Windows, use the OpenSSH client.

On a server with Grid on its path, use `vapor-grid` in place of `~/.local/bin/vapor-grid`. If a probe fails, check the SSH user’s noninteractive path, Git status, and `vapor-grid status` there. Grid checks available Linux memory, including [cgroup v2 limits](https://docs.kernel.org/admin-guide/cgroup-v2.html) under `/sys/fs/cgroup`. An incoming check must fit the queue and available memory. Use an estimate that fits the job or pick a larger server.

```text
Help me connect my Linux server to Vapor Grid using https://vapor.town/docs/grid#host. Confirm the SSH alias, dedicated user, repository, and check with me. Ask before changing either computer. Stop on unknown host keys or checkout differences. Verify both revisions, install Grid, and connect the check. Show me the probe result before running any job. Leave SSH settings, credentials, and firewall rules alone.
```

## Send a Cargo or Swift source copy between Macs

This mode uses the [Python tools for Mac](#install-the-mac-wrappers) on both Macs. Use the Rust executable and named checks for a prepared checkout.

**Only approve code and machines you trust.** A build can execute scripts with the permissions of the remote SSH account. Use a dedicated account. The temporary home directory is not a security sandbox. Review the working files and command arguments for secrets before enabling remote work.

1. Set up an SSH alias such as `builder` and verify its host key yourself. Both Macs need Homebrew Python and matching tools. Grid uses Homebrew Rust for Cargo and the system Swift command for Swift. For packages that use XCTest, check that `env -u DEVELOPER_DIR xcrun --find xctest` finds the test runner on each Mac that will run the tests.
2. In a self-contained Git checkout, preview the paths Grid can send. Use `swift` instead of `cargo` for a Swift package.

   ```sh
   vapor-grid files cargo
   ```

3. Create the configuration directory in your home folder.

   ```sh
   mkdir -p "$HOME/.config/vapor-grid"
   ```

4. Save the following example as `~/.config/vapor-grid/remote.json`. Replace the host and checkout path. Only you should have write access. Each linked worktree needs its own entry.

   ```json
   {
     "host": "builder",
     "projects": { "~/src/sample": ["cargo"] }
   }
   ```

5. Confirm the host, then run the check. A host listing reads settings without opening an SSH connection.

   ```sh
   vapor-grid hosts
   ```

   ```sh
   vapor-grid run -- cargo test
   ```

Grid tries local capacity first. A busy Mac can send Cargo check, Clippy, Cargo test, or Swift test to one remote slot. The worker checks power, CPU, memory, disk, architecture, and tool versions before accepting source. Output-producing builds stay local unless you choose `--verify-only` for a disposable Cargo or Swift build. Use `VAPOR_GRID_LOCAL=1` to require local execution.

Grid sends selected tracked paths with their working bytes, including uncommitted edits. The [selection rules](placement.py) omit paths outside conventional package layouts. An untracked, non-ignored file blocks transfer. Ignored inputs, Git history, local caches, and local credentials outside the selected files are absent. File names cannot identify every secret. Keep projects with private inputs, custom toolchains, or machine-specific dependencies local.

For a reviewed Cargo text fixture outside the selected paths, replace the project’s tool array with an object containing `"tools": ["cargo"]` and `"cargo_inputs_sha256"`. Map each relative path in that object to its lowercase SHA-256 digest. For example, use `shasum -a 256 docs/input.txt` after reading the file. The pinned bytes must match the Git index and the working file. A changed pin, unsupported include, excluded path, or inherited Cargo configuration keeps the check local. A build script can read inputs the filter cannot detect. Use a prepared checkout for such projects.

## When a command waits

On Linux and Windows, the default pool is at most 20 GB or the computer’s memory, whichever is smaller. On macOS, the default is 20 GB. Grid reduces this pool as memory or CPU pressure rises. It pauses local starts when compressed memory exceeds 40% on macOS, available memory falls below 10% on Linux or Windows, sustained load reaches twice the core count on macOS or Linux, or a required reading is missing. Set `pool_gb` and `max_wait` in `~/.config/vapor-grid/config.json` to change the pool and the wait in seconds.

If no slot opens within 900 seconds by default, Grid reports that the job did not start and exits 75. The wait for `swiftc` is capped at 120 seconds. Once Grid commits a remote job, a lost SSH connection can leave its outcome unknown. Check the remote host before retrying. Grid does not replay that command.

The native queue accepts `"disk_reserve_gib": 20` and `"disk_per_job_gib": 4` in the same file. At 28 GiB free, that example admits at most two local jobs. The default leaves disk limits unset. Each SSH alias has one outgoing slot by default. To use two on a particular alias, set `"remote_slots": {"builder": 2}` and allow two slots in the batch as well. The receiver makes its own admission decision.

## Build the Rust executable

Use stable Rust 1.89 or later in this checkout.

```sh
cargo install --locked --path .
```

## Install the Mac wrappers

Use Git and Homebrew Python 3.12 or later on an Apple silicon Mac. The launcher uses `/opt/homebrew/bin/python3`. Grid works without Vapor or a background service.

```sh
git clone --depth 1 https://github.com/vaportown/vapor-grid.git "$HOME/.local/share/vapor-grid"
```

```sh
mkdir -p "$HOME/.local/bin" &&
  ln -s "$HOME/.local/share/vapor-grid/grid.py" "$HOME/.local/bin/vapor-grid"
```

```sh
export PATH="$HOME/.local/bin:$PATH"
vapor-grid hosts
```

The link command stops if the destination is occupied. Check the target with `ls -l "$HOME/.local/bin/vapor-grid"` before changing it. Keep the export in your shell profile to use Grid in new terminals.

## Verify the queue

Use the native executable in the portable tests. On Windows, append `.exe` to the binary path.

```sh
cargo test --locked
cargo build --locked
python -ISB tests/native.py target/debug/vapor-grid
python -ISB tests/batch.py target/debug/vapor-grid
python -ISB tests/actions.py target/debug/vapor-grid
```

On Linux and macOS, run `python -IB tests/loopback.py target/debug/vapor-grid` with AsyncSSH installed to exercise OpenSSH, an isolated installer fixture, and a dropped connection. On all three operating systems, exercise the Python compatibility path with the same queue tests.

```sh
python -ISB -m unittest discover -p test_portable.py -v
```

On macOS, run the full tests with synthetic checkouts and disposable homes. The worker tests use local pipes in place of SSH. The Rust sample requires Homebrew Rust. The Swift sample requires Xcode with Swift 5.9 or later and XCTest selected system-wide. If the test runner is missing, the suite skips the Swift sample locally and fails on GitHub Actions.

```sh
python3 -ISB -m unittest discover -v
```

[MIT license](LICENSE)

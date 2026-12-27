# Vapor Grid

Queue builds across terminals on an Apple silicon Mac. When this Mac is busy, Vapor Grid can run eligible Cargo and Swift checks on a second Mac you trust over SSH.

## Install with Homebrew

[Homebrew](https://brew.sh) installs Grid and Python together. This command then lists the hosts without connecting to another Mac.

```sh
brew install vaportown/tap/vapor-grid &&
  vapor-grid hosts
```

If you already have Grid, run `vapor-grid hosts` alone. A fresh install prints two lines.

```text
local   This Mac
Remote checks are off.
```

To start coding sessions in Rex, [install Vapor](https://vapor.town/docs#install). If `vapor --help` lists `grid`, this command uses the same `vapor-grid` executable on your path.

```sh
vapor grid status
```

For a standalone queue, use `vapor-grid status` and [try two jobs](#share-a-queue). You don’t need Vapor or a running service.

## Ask your agent

```text
Set up Vapor Grid for local builds on this Apple silicon Mac. Reuse a working vapor-grid. If it’s missing, ask before running brew install vaportown/tap/vapor-grid. If Homebrew is missing or a file would be replaced, stop and tell me. Run vapor-grid hosts and show me the result. Leave shell settings and SSH alone.
```

[How Grid chooses a Mac](https://vapor.town/grid) · [Setup and troubleshooting](https://vapor.town/docs/grid)

## Share a queue

Run the first command in one terminal, then the second in another. Both use the same lane. The second command waits for the first to finish.

```sh
vapor-grid run --lane demo -- sleep 15
```

```sh
vapor-grid run --lane demo -- echo ready
```

Use `vapor-grid jobs` in a third terminal to see which process is waiting. Press Ctrl+C in the waiting terminal to cancel that request. Run the second command again after the first one exits.

Grid estimates how much memory Cargo and Swift need from their job counts. It reserves 6 GB for `xcodebuild` and 2 GB for other commands by default. Use `--mem 6` before the separator to reserve 6 GB instead. This estimate controls admission. The operating system controls memory use.

By default, builds that share a Cargo target and profile or Swift scratch folder take turns. Grid looks for `--target-dir`, `CARGO_TARGET_DIR`, `CARGO_BUILD_TARGET_DIR`, and `build.target-dir` in local Cargo configuration, starting where you invoke Cargo. Use a named lane for shared outputs set by `--config`, included files, or a separate Cargo home. A named lane replaces that grouping. Use the same lane for commands that share outputs. A single oversized job can run alone if the Mac has capacity.

If you [installed from source](#install-from-source), put the optional wrappers first on your path for automatic queueing in the current shell. The Homebrew formula leaves your build commands alone.

```sh
export PATH="$HOME/.local/share/vapor-grid/shims:$PATH"
```

These wrappers cover common build actions in Cargo, Swift, `swiftc`, `xcodebuild`, and `xcrun`. Help and version requests pass through. Open a fresh shell without the export to stop wrapping commands. Avoid stacking multiple queue wrappers for the same tool.

## Run checks on another Mac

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

## When a command waits

Grid reduces its default 20 GB pool as compression or load rises. It pauses local starts when compressed memory exceeds 40%, sustained load reaches twice the core count, or a reading is missing. Set `pool_gb` and `max_wait` in `~/.config/vapor-grid/config.json` to change the pool and the wait in seconds.

If no slot opens within 900 seconds by default, Grid reports that the job did not start and exits 75. The wait for `swiftc` is capped at 120 seconds. Once Grid commits a remote job, a lost SSH connection can leave its outcome unknown. Check the remote host before retrying. Grid does not replay that command.

## Install from source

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

From the repository root on macOS, run the tests with synthetic checkouts and disposable homes. The worker tests use local pipes in place of SSH. The Rust sample requires Homebrew Rust. The Swift sample requires Xcode with Swift 5.9 or later and XCTest selected system-wide. If the test runner is missing, the suite skips the Swift sample locally and fails on GitHub Actions.

```sh
python3 -ISB -m unittest discover -v
```

[MIT license](LICENSE)

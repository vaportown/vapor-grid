# Vapor Grid

Queue commands across terminals on macOS, Linux, and Windows. When two jobs use the same lane, the second waits for the first to finish. In a Node project with a test script, try this in two terminals.

```sh
vapor-grid run --lane web -- npm test
```

## Install Grid

If you already have Grid, run `vapor-grid hosts`. It lists your hosts without connecting to them.

### Apple silicon Mac

[Homebrew](https://brew.sh) installs Grid and Python.

```sh
brew install vaportown/tap/vapor-grid &&
  vapor-grid hosts
```

### Windows, Linux, or macOS with uv

Use [uv](https://docs.astral.sh/uv/getting-started/installation/) to install the source from this repository with Python 3.13. Use a terminal where [uv tools are on your path](https://docs.astral.sh/uv/concepts/tools/#the-bin-directory).

```sh
uv tool install --python 3.13 https://github.com/vaportown/vapor-grid/archive/refs/heads/main.zip
vapor-grid hosts
```

Look for your computer and `Remote checks are off.` If you use [Vapor](https://vapor.town/docs#install) on macOS or Linux, `vapor grid status` uses this same executable. On Windows, use `vapor-grid status` directly. Grid runs without a service or a login.

## Ask your agent

```text
Set up Vapor Grid for local commands on this computer. Check for vapor-grid first. Follow https://vapor.town/grid#install for this OS. On an Apple silicon Mac, use brew install vaportown/tap/vapor-grid. On Windows or Linux, use uv. Ask before installing or replacing anything. Run vapor-grid hosts and show me the result. Leave shell settings, SSH, and remote hosts alone.
```

[How Grid chooses a computer](https://vapor.town/grid) · [Setup and troubleshooting](https://vapor.town/docs/grid)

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

On macOS, if you [installed from source](#install-from-source), put the optional wrappers first on your path for automatic queueing in the current shell. The Homebrew formula leaves your build commands alone.

```sh
export PATH="$HOME/.local/share/vapor-grid/shims:$PATH"
```

These wrappers cover common build actions in Cargo, Swift, `swiftc`, `xcodebuild`, and `xcrun`. Help and version requests pass through. Open a fresh shell without the export to stop wrapping commands. Avoid stacking multiple queue wrappers for the same tool.

## Save a command

Create `.config/vapor-grid/checks.json` under your home folder. On Windows, start at `$HOME` in PowerShell. Use a private folder outside your project. If the file exists, add an entry and keep the others. Change the folder and command to match your project.

```json
{
  "web": {
    "cwd": "~/src/web",
    "command": ["npm", "test"],
    "lane": "web",
    "mem": 4
  }
}
```

List the names or run a check from any folder. Each command is an array of arguments. The name supplies the default lane. The default reservation is 2 GB.

```sh
vapor-grid check
vapor-grid check web
```

## Run a named check on another computer

Grid tries your computer first. If the lane is free but this computer lacks capacity, Grid can ask a trusted computer to run the same check by name. For two jobs in a shared lane, the second waits even if the other computer has room.

1. On the other computer, install Grid, Git, and your project’s tools. Prepare a dedicated checkout at the same commit and install its dependencies. Use a dedicated user. A command can read that user’s files and write to the checkout.
2. Save the check under the same name on that computer. Set its own folder and command, and add `"accept": true` inside the check. Only enable checks you trust anyone with access to that SSH account to run.
3. Set up an SSH alias, verify the host key, and check that `ssh builder vapor-grid check` lists the name. On your computer add `"host": "builder"` inside the check. Run `vapor-grid check web`.

Both Git roots must have the same commit and no reported changes or untracked files. Grid sends the name and commit over SSH. Each computer supplies its own arguments, environment, and dependencies. Ignored files and tool versions can differ. Use the same versions when results must match. Output and the exit code come back. Files stay on the computer that ran the check.

For local execution, omit the host or set `VAPOR_GRID_LOCAL=1`. For SSH on Windows, use an OpenSSH client and make the Grid command available in the remote account’s noninteractive shell.

## Send a Cargo or Swift source copy between Macs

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

Grid reduces its default 20 GB pool as memory or CPU pressure rises. It pauses local starts when compressed memory exceeds 40% on macOS, available memory falls below 10% on Linux or Windows, sustained load reaches twice the core count on macOS or Linux, or a required reading is missing. Set `pool_gb` and `max_wait` in `~/.config/vapor-grid/config.json` to change the pool and the wait in seconds.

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

On all three operating systems, run the queue and named check tests from this repository.

```sh
python -ISB -m unittest discover -p test_portable.py -v
```

On macOS, run the full tests with synthetic checkouts and disposable homes. The worker tests use local pipes in place of SSH. The Rust sample requires Homebrew Rust. The Swift sample requires Xcode with Swift 5.9 or later and XCTest selected system-wide. If the test runner is missing, the suite skips the Swift sample locally and fails on GitHub Actions.

```sh
python3 -ISB -m unittest discover -v
```

[MIT license](LICENSE)

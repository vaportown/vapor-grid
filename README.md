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

## When a command waits

On Linux and Windows, the default pool is at most 20 GB or the computer’s memory, whichever is smaller. On macOS, the default is 20 GB. Grid reduces this pool as memory or CPU pressure rises. It pauses local starts when compressed memory exceeds 40% on macOS, available memory falls below 10% on Linux or Windows, sustained load reaches twice the core count on macOS or Linux, or a required reading is missing. Set `pool_gb` and `max_wait` in `~/.config/vapor-grid/config.json` to change the pool and the wait in seconds.

If no slot opens within 900 seconds by default, Grid reports that the job did not start and exits 75. The wait for `swiftc` is capped at 120 seconds. Once Grid commits a remote job, a lost SSH connection can leave its outcome unknown. Check the remote host before retrying. Grid does not replay that command.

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

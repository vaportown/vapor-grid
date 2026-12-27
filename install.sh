#!/bin/sh
# The same installer runs over SSH with vapor-grid setup HOST.
set -eu
install_grid() {
    version=2026.12.27+1
    base=https://github.com/vaportown/vapor-grid/releases/download/v$version
    if [ "$(id -u)" -eq 0 ]; then
        echo "Sign in as a dedicated user without root access." >&2
        exit 1
    fi
    case "$(uname -s)-$(uname -m)" in
        Linux-x86_64) target=x86_64-unknown-linux-musl ;;
        Linux-aarch64|Linux-arm64) target=aarch64-unknown-linux-musl ;;
        Darwin-arm64) target=aarch64-apple-darwin ;;
        Darwin-x86_64) target=x86_64-apple-darwin ;;
        *) echo "Build Grid from source for this platform." >&2; exit 1 ;;
    esac
    name=vapor-grid-$target
    dir="$HOME/.local/bin"
    dest="$dir/vapor-grid"
    current=$(command -v vapor-grid || true)
    if [ -z "$current" ] && [ -x "$dest" ]; then current="$dest"; fi
    if [ -n "$current" ]; then
        echo "Keeping $current"
        if ! installed=$("$current" --version 2>/dev/null); then
            echo "To switch to Rust, upgrade vapor-grid with Homebrew or remove the uv tool and retry." >&2
            exit 1
        fi
        echo "$installed"
        return
    fi
    for tool in curl awk mktemp; do
        command -v "$tool" >/dev/null || { echo "Install $tool and retry." >&2; exit 1; }
    done
    umask 077
    mkdir -p "$dir"
    work=$(mktemp -d "$dir/.grid.XXXXXXXX")
    trap 'rm -f "$work/binary" "$work/checksums"; rmdir "$work"' EXIT
    trap 'exit 1' HUP INT TERM
    curl -fsSL --proto '=https' --proto-redir '=https' "$base/SHA256SUMS" -o "$work/checksums"
    curl -fsSL --proto '=https' --proto-redir '=https' "$base/$name" -o "$work/binary"
    expected=$(awk -v file="$name" '$2 == file {print $1}' "$work/checksums")
    if command -v sha256sum >/dev/null; then
        actual=$(sha256sum "$work/binary")
    else
        actual=$(shasum -a 256 "$work/binary")
    fi
    if [ -z "$expected" ] || [ "$expected" != "$(printf '%s\n' "$actual" | awk '{print $1}')" ]; then
        echo "Grid download failed SHA-256 verification." >&2
        exit 1
    fi
    chmod 700 "$work/binary"
    [ ! -e "$dest" ] && [ ! -L "$dest" ] || { echo "Check $dest before installing." >&2; exit 1; }
    ln "$work/binary" "$dest"
    "$dest" --version
    echo 'Installed ~/.local/bin/vapor-grid. Run ~/.local/bin/vapor-grid hosts to check it.'
}
install_grid

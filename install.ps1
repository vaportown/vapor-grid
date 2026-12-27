# Install for this Windows user and expose the program in this terminal.
& {
    $ErrorActionPreference = 'Stop'
    $version = '2026.12.27+1'
    $base = "https://github.com/vaportown/vapor-grid/releases/download/v$version"
    $name = 'vapor-grid-x86_64-pc-windows-msvc.exe'
    $dir = Join-Path $HOME '.local\bin'
    $exe = Join-Path $dir 'vapor-grid.exe'
    $found = Get-Command vapor-grid -CommandType Application -ErrorAction SilentlyContinue
    if ($found) {
        Write-Output "Keeping $($found.Source)"
        $installed = & $found.Source --version
        if ($LASTEXITCODE) { throw 'To switch to Rust, remove the uv tool and retry.' }
        Write-Output $installed
        return
    }
    if (-not (Test-Path -LiteralPath $exe)) {
        New-Item -Type Directory -Force -Path $dir | Out-Null
        $tmp = Join-Path $dir ([IO.Path]::GetRandomFileName())
        try {
            $manifest = Invoke-RestMethod "$base/SHA256SUMS"
            if ($manifest -is [byte[]]) { $manifest = [Text.Encoding]::UTF8.GetString($manifest) }
            $pattern = '(?m)^([a-fA-F0-9]{64}) +'+[regex]::Escape($name)+'\r?$'
            $expected = [regex]::Match([string]$manifest, $pattern).Groups[1].Value
            if (-not $expected) { throw 'Grid checksum missing.' }
            Invoke-WebRequest -UseBasicParsing -Uri "$base/$name" -OutFile $tmp
            if ((Get-FileHash -Algorithm SHA256 -LiteralPath $tmp).Hash -ne $expected) {
                throw 'Grid download failed SHA-256 verification.'
            }
            [IO.File]::Move($tmp, $exe)
        } finally {
            if (Test-Path -LiteralPath $tmp) { Remove-Item -LiteralPath $tmp }
        }
    }
    $env:PATH = "$dir;$env:PATH"
    $installed = & $exe --version
    if ($LASTEXITCODE) { throw 'Check your installation before replacing it.' }
    Write-Output $installed
    Write-Output 'Use $HOME\.local\bin\vapor-grid.exe or add its folder to your user path in new terminals.'
}

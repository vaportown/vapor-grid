param([string]$Asset)
$ErrorActionPreference = 'Stop'
$folder = Join-Path $env:RUNNER_TEMP ([IO.Path]::GetRandomFileName())
$oldPath = $env:PATH
try {
    New-Item -Type Directory -Path $folder | Out-Null
    $script = Get-Content -Raw install.ps1
    $fixture = [scriptblock]::Create($script.Replace('$HOME', '$folder'))
    $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $Asset).Hash
    function Invoke-RestMethod { "$hash  $Asset" }
    function Invoke-WebRequest { param([switch]$UseBasicParsing, [string]$Uri, [string]$OutFile)
        if (-not $Uri.EndsWith("/$Asset")) { throw 'Wrong binary' }
        Copy-Item -LiteralPath $Asset -Destination $OutFile
    }
    & $fixture
    & $fixture
    if ((vapor-grid --version) -ne 'vapor-grid 2026.12.27+1') { throw 'Wrong installed version' }
} finally {
    $env:PATH = $oldPath
    Remove-Item -LiteralPath $folder -Recurse -Force
}

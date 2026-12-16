# Builds this checkout and installs it with distribution/install.ps1, from a
# zip like a release's: PATH set, running terminals kept.
$ErrorActionPreference = "Stop"
Set-Location "$PSScriptRoot\.."
cargo build --release --locked
if ($LASTEXITCODE) { exit $LASTEXITCODE }
& "$PSScriptRoot\fetch-conpty.ps1" -Dest target\release
$tmp = Join-Path ([IO.Path]::GetTempPath()) "hc-local-$PID"
New-Item -ItemType Directory -Force $tmp | Out-Null
# The installer deletes the zip and itself when done: hand it copies.
Copy-Item distribution\install.ps1 $tmp
$stage = Join-Path $tmp "hc"
New-Item -ItemType Directory -Force $stage | Out-Null
Copy-Item target\release\herdr-core.exe, target\release\torcho.exe $stage
Copy-Item -Recurse target\release\conpty (Join-Path $stage "conpty")
Copy-Item scripts\install-sidebar.ps1 $stage
Copy-Item -Recurse packaging\herdr-sidebar (Join-Path $stage "herdr-sidebar")
& "$env:SystemRoot\System32\tar.exe" -a -cf "$tmp\hc.zip" -C $stage herdr-core.exe torcho.exe conpty install-sidebar.ps1 herdr-sidebar
if ($LASTEXITCODE) { exit $LASTEXITCODE }
powershell -NoProfile -ExecutionPolicy Bypass -File "$tmp\install.ps1" "$tmp\hc.zip"
$code = $LASTEXITCODE
Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
exit $code

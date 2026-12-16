# Deploys torcho's sidebar bundle into a Herdr Desktop config root and can
# restore a backup: install-sidebar.ps1 [<install backup dir>] | -Restore <sidebar backup>
# Windows mirror of scripts/install-sidebar.sh.
[CmdletBinding()]
param(
    [Parameter(Position = 0)][string]$InstallBackup,
    [string]$Restore
)
$ErrorActionPreference = "Stop"

function Say([string]$message) { Write-Host $message }
function Write-Fail([string]$message) { [Console]::Error.WriteLine("install-sidebar: $message") }
function Fail([string]$message) { throw $message }

function Get-ItemOrNull([string]$path) {
    return Get-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
}

function Get-RawTarget($item) {
    $target = @($item.Target)[0]
    return [string]$target
}

function Remove-Entry([string]$path) {
    $item = Get-ItemOrNull $path
    if (-not $item) { return }
    if ($item.LinkType) {
        if ($item.PSIsContainer) { [IO.Directory]::Delete($path, $false) } else { [IO.File]::Delete($path) }
    } elseif ($item.PSIsContainer) {
        Remove-Item -LiteralPath $path -Recurse -Force
    } else {
        Remove-Item -LiteralPath $path -Force
    }
}

function Copy-FileBytes([string]$source, [string]$destination) {
    $dir = Split-Path -Parent $destination
    if ($dir -and -not (Test-Path -LiteralPath $dir)) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    [IO.File]::WriteAllBytes($destination, [IO.File]::ReadAllBytes($source))
}

# Dereferences symlinks inside the tree, like the shell script's cp -RL.
function Copy-Tree([string]$source, [string]$destination) {
    $sourceItem = Get-ItemOrNull $source
    if (-not $sourceItem) { Fail "copy source does not exist: $source" }
    if (-not $sourceItem.PSIsContainer) { Copy-FileBytes $source $destination; return }
    New-Item -ItemType Directory -Force -Path $destination | Out-Null
    foreach ($entry in Get-ChildItem -LiteralPath $source -Force) {
        $to = Join-Path $destination $entry.Name
        if ($entry.PSIsContainer) { Copy-Tree $entry.FullName $to } else { Copy-FileBytes $entry.FullName $to }
    }
}

function Same-Bytes([string]$left, [string]$right) {
    if (-not (Test-Path -LiteralPath $left) -or -not (Test-Path -LiteralPath $right)) { return $false }
    $a = [IO.File]::ReadAllBytes($left)
    $b = [IO.File]::ReadAllBytes($right)
    if ($a.Length -ne $b.Length) { return $false }
    for ($i = 0; $i -lt $a.Length; $i++) {
        if ($a[$i] -ne $b[$i]) { return $false }
    }
    return $true
}

function Get-FileMap([string]$dir) {
    $map = @{}
    if (-not (Test-Path -LiteralPath $dir)) { return $map }
    $base = (Get-Item -LiteralPath $dir).FullName.TrimEnd("\")
    foreach ($file in Get-ChildItem -LiteralPath $dir -Recurse -File -Force) {
        $relative = $file.FullName.Substring($base.Length + 1)
        $map[$relative] = $file.FullName
    }
    return $map
}

function Same-Tree([string]$left, [string]$right) {
    $a = Get-FileMap $left
    $b = Get-FileMap $right
    if ($a.Count -ne $b.Count) { return $false }
    foreach ($key in $a.Keys) {
        if (-not $b.ContainsKey($key)) { return $false }
        if (-not (Same-Bytes $a[$key] $b[$key])) { return $false }
    }
    return $true
}

function New-Link([string]$path, [string]$target) {
    $parent = Split-Path -Parent $path
    if ($parent -and -not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
    $item = Get-ItemOrNull $path
    if ($item) { Remove-Entry $path }
    $isDir = Test-Path -LiteralPath $target -PathType Container
    $flag = if ($isDir) { "/D " } else { "" }
    $line = "mklink $flag`"$path`" `"$target`""
    $out = & cmd.exe /c $line 2>&1
    if ($LASTEXITCODE -ne 0) {
        try {
            New-Item -ItemType SymbolicLink -Path $path -Target $target -ErrorAction Stop | Out-Null
        } catch {
            Fail "cannot create link ${path} -> ${target} ($out)"
        }
    }
}

function Read-JsonFile([string]$path) {
    $empty = New-Object PSObject
    if (-not (Test-Path -LiteralPath $path)) { return $empty }
    $raw = [IO.File]::ReadAllText($path)
    if (-not $raw.Trim()) { return $empty }
    try {
        $parsed = $raw | ConvertFrom-Json
    } catch {
        # Windows PowerShell 5.1 rejects some valid property names that Herdr
        # Desktop writes (an empty parent id is fine, dots inside keys are not);
        # the JavaScript serializer reads them into dictionaries.
        Add-Type -AssemblyName System.Web.Extensions
        $serializer = New-Object System.Web.Script.Serialization.JavaScriptSerializer
        $serializer.MaxJsonLength = 104857600
        $parsed = $serializer.DeserializeObject($raw)
    }
    if ($null -eq $parsed) { return $empty }
    if (-not (($parsed -is [System.Management.Automation.PSCustomObject]) -or ($parsed -is [System.Collections.IDictionary]))) {
        Fail "$path is not a JSON object"
    }
    return $parsed
}

function Test-JsonProperty($object, [string]$name) {
    if ($object -is [System.Collections.IDictionary]) { return $object.Contains($name) }
    return $object.PSObject.Properties.Name -contains $name
}

function Get-JsonProperty($object, [string]$name) {
    if ($object -is [System.Collections.IDictionary]) {
        if ($object.Contains($name)) { return $object[$name] }
        return $null
    }
    if ($object.PSObject.Properties.Name -contains $name) { return $object.$name }
    return $null
}

function Get-JsonProperties($object) {
    if ($object -is [System.Collections.IDictionary]) {
        $pairs = @()
        foreach ($key in $object.Keys) { $pairs += New-Object PSObject -Property @{ Name = $key; Value = $object[$key] } }
        return $pairs
    }
    return @($object.PSObject.Properties | ForEach-Object { New-Object PSObject -Property @{ Name = $_.Name; Value = $_.Value } })
}

function Set-JsonProperty($object, [string]$name, $value) {
    if ($object -is [System.Collections.IDictionary]) {
        $object[$name] = $value
        return
    }
    if ($object.PSObject.Properties.Name -contains $name) {
        $object.$name = $value
    } else {
        $object | Add-Member -MemberType NoteProperty -Name $name -Value $value
    }
}

function Write-JsonFile([string]$path, $object) {
    $text = ($object | ConvertTo-Json -Depth 100) + "`n"
    $tmp = "$path.tmp"
    [IO.File]::WriteAllText($tmp, $text, (New-Object System.Text.UTF8Encoding($false)))
    Move-Item -LiteralPath $tmp -Destination $path -Force
}

function Read-Meta([string]$path) {
    $map = @{}
    foreach ($line in [IO.File]::ReadAllLines($path)) {
        $at = $line.IndexOf("=")
        if ($at -gt 0) { $map[$line.Substring(0, $at)] = $line.Substring($at + 1) }
    }
    return $map
}

function Get-Meta($meta, [string]$key) {
    if ($meta.ContainsKey($key)) { return $meta[$key] }
    return ""
}

function Invoke-HerdrApp([string]$configRoot, [string[]]$arguments) {
    $saved = $env:HERDR_APP_HOME
    $savedPreference = $ErrorActionPreference
    $env:HERDR_APP_HOME = $configRoot
    $ErrorActionPreference = "Continue"
    try {
        return & herdr-app @arguments
    } finally {
        $ErrorActionPreference = $savedPreference
        if ($null -eq $saved) {
            Remove-Item Env:HERDR_APP_HOME -ErrorAction SilentlyContinue
        } else {
            $env:HERDR_APP_HOME = $saved
        }
    }
}

function Restore-Sidebar([string]$backup) {
    $metaPath = Join-Path $backup "meta.txt"
    if (-not (Test-Path -LiteralPath $metaPath)) { Fail "backup metadata not found: $metaPath" }
    $meta = Read-Meta $metaPath
    $root = Get-Meta $meta "root"
    if (-not $root) { Fail "backup metadata names no config root: $metaPath" }

    $modsKind = Get-Meta $meta "mods_kind"
    $modsPath = Join-Path $root "mods"
    if ($modsKind -eq "symlink") {
        $target = Get-Meta $meta "mods_target"
        Remove-Entry $modsPath
        New-Link $modsPath $target
        $item = Get-ItemOrNull $modsPath
        if (-not $item -or -not $item.LinkType -or (Get-RawTarget $item) -ne $target) { Fail "mods symlink was not restored" }
    } elseif ($modsKind -eq "dir") {
        Remove-Entry $modsPath
        Copy-Tree (Join-Path $backup "mods") $modsPath
        if (-not (Same-Tree (Join-Path $backup "mods") $modsPath)) { Fail "mods content differs after restore" }
    } elseif ($modsKind -eq "absent") {
        Remove-Entry $modsPath
    } else {
        Fail "unknown mods kind in $metaPath"
    }

    $layoutsDir = Join-Path $root "layouts"
    if (-not (Test-Path -LiteralPath $layoutsDir)) { New-Item -ItemType Directory -Force -Path $layoutsDir | Out-Null }
    $layoutPath = Join-Path $layoutsDir "main-roles.json"
    $layoutKind = Get-Meta $meta "layout_kind"
    if ($layoutKind -eq "file") {
        Remove-Entry $layoutPath
        Copy-FileBytes (Join-Path $backup "layouts/main-roles.json") $layoutPath
        if (-not (Same-Bytes (Join-Path $backup "layouts/main-roles.json") $layoutPath)) { Fail "layout differs after restore" }
    } elseif ($layoutKind -eq "absent") {
        Remove-Entry $layoutPath
    } else {
        Fail "unknown layout kind in $metaPath"
    }

    $settingsPath = Join-Path $root "settings.json"
    $settingsKind = Get-Meta $meta "settings_kind"
    $originalSettings = Join-Path $backup "settings.original.json"
    if ($settingsKind -eq "symlink") {
        $target = Get-Meta $meta "settings_target"
        Remove-Entry $settingsPath
        New-Link $settingsPath $target
        $item = Get-ItemOrNull $settingsPath
        if (-not $item -or -not $item.LinkType -or (Get-RawTarget $item) -ne $target) { Fail "settings symlink was not restored" }
        if (-not (Same-Bytes $originalSettings $settingsPath)) { Fail "settings content differs after restore" }
    } elseif ($settingsKind -eq "real") {
        Remove-Entry $settingsPath
        Copy-FileBytes $originalSettings $settingsPath
        if (-not (Same-Bytes $originalSettings $settingsPath)) { Fail "settings differs after restore" }
    } elseif ($settingsKind -eq "absent") {
        Remove-Entry $settingsPath
    } else {
        Fail "unknown settings kind in $metaPath"
    }

    $sharedPath = Join-Path $root "shared.json"
    $sharedKind = Get-Meta $meta "shared_kind"
    if ($sharedKind -eq "file") {
        Remove-Entry $sharedPath
        Copy-FileBytes (Join-Path $backup "shared.original.json") $sharedPath
        if (-not (Same-Bytes (Join-Path $backup "shared.original.json") $sharedPath)) { Fail "shared differs after restore" }
    } elseif ($sharedKind -eq "absent") {
        Remove-Entry $sharedPath
    } else {
        Fail "unknown shared kind in $metaPath"
    }
}

if ($Restore -and $InstallBackup) { Fail "usage: install-sidebar.ps1 [<install backup dir>] | -Restore <sidebar backup>" }
if ($Restore) {
    try {
        Restore-Sidebar $Restore
        Say "install-sidebar: restored sidebar state from $Restore"
        exit 0
    } catch {
        Write-Fail $_.Exception.Message
        exit 1
    }
}

if ($env:HC_INSTALL_NO_SIDEBAR -eq "1") {
    Say "install-sidebar: skipping sidebar deployment (HC_INSTALL_NO_SIDEBAR=1)"
    exit 0
}

$userHome = $env:HOME
if (-not $userHome) { $userHome = $env:USERPROFILE }
$root = $env:HERDR_APP_CONFIG_DIR
if (-not $root) {
    if (-not $userHome) { Fail "set HOME or USERPROFILE, or set HERDR_APP_CONFIG_DIR" }
    $root = Join-Path $userHome ".config\herdr-app"
}
$rollbackRoot = $env:HC_ROLLBACK_DIR
if (-not $rollbackRoot) {
    if (-not $userHome) { Fail "set HOME or USERPROFILE, or set HC_ROLLBACK_DIR" }
    $rollbackRoot = Join-Path $userHome ".local\share\herdr-core\backups"
}

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$bundle = $env:HERDR_SIDEBAR_BUNDLE
if (-not $bundle) {
    $repoCandidate = Join-Path (Split-Path -Parent $scriptDir) "packaging\herdr-sidebar"
    $localCandidate = Join-Path $scriptDir "herdr-sidebar"
    if (Test-Path -LiteralPath $repoCandidate -PathType Container) { $bundle = $repoCandidate }
    elseif (Test-Path -LiteralPath $localCandidate -PathType Container) { $bundle = $localCandidate }
    else { Fail "sidebar bundle not found beside $scriptDir" }
}
$bundleMods = Join-Path $bundle "mods\sheet-side-roles"
$bundleLayout = Join-Path $bundle "layouts\main-roles.json"
$bundleFragment = Join-Path $bundle "settings-fragment.json"
if (-not (Test-Path -LiteralPath $bundleMods -PathType Container) -or -not (Test-Path -LiteralPath $bundleLayout -PathType Leaf) -or -not (Test-Path -LiteralPath $bundleFragment -PathType Leaf)) {
    Fail "sidebar bundle is incomplete: $bundle"
}

$timestamp = (Get-Date).ToUniversalTime().ToString("yyyyMMdd'T'HHmmss'Z'") + "-$PID"
if ($InstallBackup) {
    $backup = Join-Path $InstallBackup "sidebar"
} else {
    $backup = Join-Path $rollbackRoot "sidebar-$timestamp"
}
$backupLayouts = Join-Path $backup "layouts"
$rootLayouts = Join-Path $root "layouts"
New-Item -ItemType Directory -Force -Path $backupLayouts, $rootLayouts | Out-Null

$modsPath = Join-Path $root "mods"
$modsKind = "absent"
$modsTarget = ""
$modsItem = Get-ItemOrNull $modsPath
if ($modsItem -and $modsItem.LinkType) {
    $modsKind = "symlink"
    $modsTarget = Get-RawTarget $modsItem
    Copy-Tree $modsTarget (Join-Path $backup "mods")
} elseif ($modsItem -and $modsItem.PSIsContainer) {
    $modsKind = "dir"
    Copy-Tree $modsPath (Join-Path $backup "mods")
} elseif ($modsItem) {
    Fail "$modsPath is neither a directory nor a symlink"
}

$layoutPath = Join-Path $rootLayouts "main-roles.json"
$layoutItem = Get-ItemOrNull $layoutPath
$layoutKind = "absent"
if ($layoutItem) {
    $layoutKind = "file"
    Copy-FileBytes $layoutPath (Join-Path $backupLayouts "main-roles.json")
}

$settingsPath = Join-Path $root "settings.json"
$settingsItem = Get-ItemOrNull $settingsPath
$settingsKind = "absent"
$settingsTarget = ""
if ($settingsItem -and $settingsItem.LinkType) {
    $settingsKind = "symlink"
    $settingsTarget = Get-RawTarget $settingsItem
    if (-not (Test-Path -LiteralPath $settingsPath -PathType Leaf)) { Fail "settings symlink does not resolve to a file: $settingsTarget" }
    Copy-FileBytes $settingsPath (Join-Path $backup "settings.original.json")
} elseif ($settingsItem -and -not $settingsItem.PSIsContainer) {
    $settingsKind = "real"
    Copy-FileBytes $settingsPath (Join-Path $backup "settings.original.json")
} elseif ($settingsItem) {
    Fail "$settingsPath is not a regular file"
}

$sharedPath = Join-Path $root "shared.json"
$sharedItem = Get-ItemOrNull $sharedPath
$sharedKind = "absent"
if ($sharedItem -and ($sharedItem.LinkType -or -not $sharedItem.PSIsContainer)) {
    $sharedKind = "file"
    Copy-FileBytes $sharedPath (Join-Path $backup "shared.original.json")
}

$metaLines = @(
    "root=$root"
    "mods_kind=$modsKind"
    "mods_target=$modsTarget"
    "layout_kind=$layoutKind"
    "settings_kind=$settingsKind"
    "settings_target=$settingsTarget"
    "shared_kind=$sharedKind"
    "bundle=$bundle"
)
[IO.File]::WriteAllText((Join-Path $backup "meta.txt"), (($metaLines -join "`n") + "`n"), (New-Object System.Text.UTF8Encoding($false)))
New-Item -ItemType Directory -Force -Path $rollbackRoot | Out-Null
$latest = Join-Path $rollbackRoot "latest-sidebar"
try {
    New-Link $latest $backup
} catch {
    Write-Warning "install-sidebar: could not update $latest ($($_.Exception.Message))"
}
Say "install-sidebar: backed up existing sidebar state to $backup"

$committed = $false
try {
    if ($modsKind -eq "symlink") {
        $staged = Join-Path $root ".mods.install.$PID"
        Remove-Entry $staged
        Copy-Tree $modsTarget $staged
        Remove-Entry (Join-Path $staged "sheet-side-roles")
        Copy-Tree $bundleMods (Join-Path $staged "sheet-side-roles")
        Remove-Entry $modsPath
        Move-Item -LiteralPath $staged -Destination $modsPath
        Say "install-sidebar: materialized mods as a real directory and reported symlink target $modsTarget"
    } else {
        New-Item -ItemType Directory -Force -Path $modsPath | Out-Null
        Remove-Entry (Join-Path $modsPath "sheet-side-roles")
        Copy-Tree $bundleMods (Join-Path $modsPath "sheet-side-roles")
    }

    Remove-Entry $layoutPath
    Copy-FileBytes $bundleLayout $layoutPath

    if ($settingsKind -eq "symlink") {
        $staged = Join-Path $root ".settings.install.$PID"
        Copy-FileBytes $settingsPath $staged
        Remove-Entry $settingsPath
        Move-Item -LiteralPath $staged -Destination $settingsPath
        Say "install-sidebar: replaced settings symlink with a real copy (source link target $settingsTarget)"
    }
    $settings = Read-JsonFile $settingsPath
    $fragment = Read-JsonFile $bundleFragment
    $layouts = $null
    if (Test-JsonProperty $settings "layouts") { $layouts = Get-JsonProperty $settings "layouts" }
    if (-not (($layouts -is [System.Management.Automation.PSCustomObject]) -or ($layouts -is [System.Collections.IDictionary]))) {
        $layouts = New-Object PSObject
        Set-JsonProperty $settings "layouts" $layouts
    }
    foreach ($entry in (Get-JsonProperties (Get-JsonProperty $fragment "layouts"))) {
        Set-JsonProperty $layouts $entry.Name $entry.Value
    }
    Write-JsonFile $settingsPath $settings
    Say "install-sidebar: merged layouts.main-roles into $settingsPath"

    $herdrApp = Get-Command herdr-app -ErrorAction SilentlyContinue
    $switched = $false
    if ($herdrApp) {
        Invoke-HerdrApp $root @("status") 2>$null | Out-Null
        $running = ($LASTEXITCODE -eq 0)
        if ($running) {
            $commands = (Invoke-HerdrApp $root @("commands") 2>$null | Out-String)
            if ($commands -match '"layout\.switch"') {
                Invoke-HerdrApp $root @("do", "layout.switch", '{"name":"main-roles"}') | Out-Null
                if ($LASTEXITCODE -ne 0) { Fail "herdr-app layout.switch main-roles failed" }
                $switched = $true
                Say "install-sidebar: activated layout main-roles through herdr-app layout.switch"
            }
        }
    }
    if (-not $switched) {
        $sharedItem = Get-ItemOrNull $sharedPath
        if ($sharedItem -and $sharedItem.LinkType) {
            $staged = Join-Path $root ".shared.install.$PID"
            Copy-FileBytes $sharedPath $staged
            Remove-Entry $sharedPath
            Move-Item -LiteralPath $staged -Destination $sharedPath
        }
        $shared = Read-JsonFile $sharedPath
        Set-JsonProperty $shared "layout" "main-roles"
        Write-JsonFile $sharedPath $shared
        Say "install-sidebar: activated layout main-roles in $sharedPath (herdr-app not running or layout.switch unavailable)"
    }

    if ($herdrApp) {
        Say "install-sidebar: checking mod with herdr-app check $modsPath\sheet-side-roles"
        Invoke-HerdrApp $root @("check", (Join-Path $modsPath "sheet-side-roles"))
        if ($LASTEXITCODE -ne 0) { Fail "herdr-app check failed for $(Join-Path $modsPath 'sheet-side-roles')" }
    } else {
        Say "install-sidebar: herdr-app is not on PATH; skipped herdr-app check"
    }

    $committed = $true
    Say "install-sidebar: deployed bundle $bundle to $root; backup: $backup"
    Say "install-sidebar: Herdr Desktop was not restarted; restart it if the sidebar mod does not reload on its own"
} catch {
    $message = $_.Exception.Message
    if (-not $committed) {
        [Console]::Error.WriteLine("install-sidebar: deployment failed; rolling back from $backup")
        try {
            Restore-Sidebar $backup
        } catch {
            [Console]::Error.WriteLine("install-sidebar: rollback failed; backup kept at $backup ($($_.Exception.Message))")
        }
    }
    Write-Fail $message
    exit 1
}
exit 0

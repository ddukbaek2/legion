[CmdletBinding()]
param(
    [switch]$ServerOnly,
    [switch]$ClientOnly,
    [switch]$Service,
    [string]$Version = "latest",
    [string]$BinDir = (Join-Path $env:LOCALAPPDATA "legion\bin"),
    [string]$DataDir = (Join-Path $env:USERPROFILE "legion\data"),
    [string]$Bind = "0.0.0.0:12910",
    [switch]$Uninstall,
    [switch]$Help
)

$ErrorActionPreference = "Stop"
$Repository = "ddukbaek2/legion"
$ScheduledTaskName = "LegionServer"

function Show-Usage {
    $usageText = @"
legion, vexillum & recension Windows installer

Usage:
  irm https://raw.githubusercontent.com/ddukbaek2/legion/release/scripts/install.ps1 | iex
  powershell -ExecutionPolicy Bypass -File scripts\install.ps1 [options]

Options:
  -Service         Install binaries and register/start LegionServer logon task
  -ClientOnly      Install vexillum.exe only
  -ServerOnly      Install legion.exe + recension.exe only
  -Version <tag>   Specific release tag (e.g. v0.3.0), default: latest
  -BinDir <dir>    Binary install path (default: %LOCALAPPDATA%\legion\bin)
  -DataDir <dir>   Server data path for -Service (default: %USERPROFILE%\legion\data)
  -Bind <addr>     Bind address for -Service (default: 0.0.0.0:12910)
  -Uninstall       Remove scheduled task and binaries (preserves DataDir)
  -Help            Show this help message
"@
    Write-Output $usageText
}

function Write-InstallerInfo {
    param([string]$Message)
    Write-Output ("[legion-install] " + $Message)
}

if ($Help) {
    Show-Usage
    exit 0
}

if ($ServerOnly -and $ClientOnly) {
    throw "Cannot combine -ServerOnly and -ClientOnly."
}

if ($Service -and $ClientOnly) {
    throw "-Service requires legion.exe (cannot use with -ClientOnly)."
}

$installServer = -not $ClientOnly
$installClient = -not $ServerOnly

if ($Uninstall) {
    $existingTask = Get-ScheduledTask -TaskName $ScheduledTaskName -ErrorAction SilentlyContinue
    if ($null -ne $existingTask) {
        Write-InstallerInfo ("Stopping and removing scheduled task: " + $ScheduledTaskName)
        Stop-ScheduledTask -TaskName $ScheduledTaskName -ErrorAction SilentlyContinue
        Unregister-ScheduledTask -TaskName $ScheduledTaskName -Confirm:$false -ErrorAction SilentlyContinue
    }
    $serverExePath = Join-Path $BinDir "legion.exe"
    $clientExePath = Join-Path $BinDir "vexillum.exe"
    $migratorExePath = Join-Path $BinDir "recension.exe"
    if (Test-Path $serverExePath) {
        Remove-Item -Force $serverExePath
    }
    if (Test-Path $clientExePath) {
        Remove-Item -Force $clientExePath
    }
    if (Test-Path $migratorExePath) {
        Remove-Item -Force $migratorExePath
    }
    foreach ($aliasName in @("vx.cmd", "vex.cmd", "vexil.cmd")) {
        $aliasPath = Join-Path $BinDir $aliasName
        if (Test-Path $aliasPath) {
            $aliasBody = Get-Content -Path $aliasPath -Raw -ErrorAction SilentlyContinue
            if ($null -ne $aliasBody -and $aliasBody -match "vexillum") {
                Remove-Item -Force $aliasPath
            }
        }
    }
    Write-InstallerInfo ("Removed binaries from " + $BinDir + ". Data directory preserved: " + $DataDir)
    exit 0
}

function Resolve-ReleaseTag {
    param([string]$RequestedVersion)
    if ($RequestedVersion -ne "latest") {
        if ($RequestedVersion.StartsWith("v")) {
            return $RequestedVersion
        }
        else {
            return ("v" + $RequestedVersion)
        }
    }

    $apiUrl = "https://api.github.com/repos/$Repository/releases/latest"
    $headers = @{
        "Accept" = "application/vnd.github+json"
        "User-Agent" = "legion-installer"
    }
    $releaseInfo = Invoke-RestMethod -Uri $apiUrl -Headers $headers
    $tagName = [string]$releaseInfo.tag_name
    if ([string]::IsNullOrWhiteSpace($tagName)) {
        throw "Could not determine latest release tag."
    }
    return $tagName
}

$resolvedTag = Resolve-ReleaseTag -RequestedVersion $Version
Write-InstallerInfo ("Target release: " + $resolvedTag + " (windows-x64)")

$tempDirectory = Join-Path $env:TEMP ("legion_install_" + [System.Guid]::NewGuid().ToString("N").Substring(0, 8))
New-Item -ItemType Directory -Force -Path $tempDirectory | Out-Null

try {
    $baseUrl = "https://github.com/$Repository/releases/download/$resolvedTag"
    $checksumPath = Join-Path $tempDirectory "SHA256SUMS.txt"
    Write-InstallerInfo "Downloading SHA256SUMS.txt..."
    Invoke-WebRequest -Uri "$baseUrl/SHA256SUMS.txt" -OutFile $checksumPath -UseBasicParsing

    $checksumLines = Get-Content -Path $checksumPath
    $checksumMap = @{}
    foreach ($line in $checksumLines) {
        $trimmedLine = $line.Trim()
        if ([string]::IsNullOrWhiteSpace($trimmedLine)) {
            continue
        }
        $parts = $trimmedLine -split "\s+", 2
        if ($parts.Length -eq 2) {
            $checksumMap[$parts[1].Trim()] = $parts[0].Trim().ToLowerInvariant()
        }
    }

    function Install-VerifiedBinary {
        param(
            [string]$AssetName,
            [string]$BinaryFilename
        )
        $downloadPath = Join-Path $tempDirectory $AssetName
        Write-InstallerInfo ("Downloading " + $AssetName + "...")
        Invoke-WebRequest -Uri "$baseUrl/$AssetName" -OutFile $downloadPath -UseBasicParsing

        if (-not $checksumMap.ContainsKey($AssetName)) {
            throw ("Checksum entry missing for " + $AssetName)
        }
        $expectedHash = $checksumMap[$AssetName]
        $actualHash = (Get-FileHash -Path $downloadPath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actualHash -ne $expectedHash) {
            throw ("SHA-256 mismatch for " + $AssetName + " (expected " + $expectedHash + ", got " + $actualHash + ")")
        }

        if (-not (Test-Path $BinDir)) {
            New-Item -ItemType Directory -Force -Path $BinDir | Out-Null
        }
        $destinationPath = Join-Path $BinDir $BinaryFilename
        if ($BinaryFilename -eq "legion.exe" -and (Test-Path $destinationPath)) {
            $runningTask = Get-ScheduledTask -TaskName $ScheduledTaskName -ErrorAction SilentlyContinue
            if ($null -ne $runningTask) {
                Stop-ScheduledTask -TaskName $ScheduledTaskName -ErrorAction SilentlyContinue
            }
            $runningProcesses = Get-Process -Name "legion" -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $destinationPath }
            if ($null -ne $runningProcesses) {
                $runningProcesses | Stop-Process -Force -ErrorAction SilentlyContinue
                Start-Sleep -Milliseconds 300
            }
        }
        Move-Item -Path $downloadPath -Destination $destinationPath -Force
        Write-InstallerInfo ("Installed " + $BinaryFilename + " -> " + $destinationPath + " (SHA-256 verified)")
    }

    if ($installServer) {
        Install-VerifiedBinary -AssetName "legion-windows-x64.exe" -BinaryFilename "legion.exe"
        Install-VerifiedBinary -AssetName "recension-windows-x64.exe" -BinaryFilename "recension.exe"
    }
    if ($installClient) {
        Install-VerifiedBinary -AssetName "vexillum-windows-x64.exe" -BinaryFilename "vexillum.exe"
        $aliasBody = "@echo off`r`n`"%~dp0vexillum.exe`" %*`r`n"
        foreach ($aliasName in @("vx.cmd", "vex.cmd", "vexil.cmd")) {
            $aliasPath = Join-Path $BinDir $aliasName
            if (Test-Path $aliasPath) {
                $existingBody = Get-Content -Path $aliasPath -Raw -ErrorAction SilentlyContinue
                if ($null -eq $existingBody -or $existingBody -notmatch "vexillum") {
                    Write-InstallerInfo ("Skipped CLI alias " + $aliasPath + " (existing file preserved)")
                    continue
                }
            }
            Set-Content -Path $aliasPath -Value $aliasBody -Encoding Ascii -NoNewline
            Write-InstallerInfo ("Created CLI alias " + $aliasPath + " -> vexillum.exe")
        }
    }

    $currentUserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($null -eq $currentUserPath) {
        $currentUserPath = ""
    }
    $pathEntries = $currentUserPath -split ";" | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
    $normalizedBinDir = $BinDir.TrimEnd("\")
    $alreadyInPath = $false
    foreach ($entry in $pathEntries) {
        if ($entry.TrimEnd("\").Equals($normalizedBinDir, [System.StringComparison]::OrdinalIgnoreCase)) {
            $alreadyInPath = $true
            break
        }
    }
    if (-not $alreadyInPath) {
        $updatedPathEntries = @($pathEntries) + @($BinDir)
        $updatedUserPath = $updatedPathEntries -join ";"
        [Environment]::SetEnvironmentVariable("Path", $updatedUserPath, "User")
        if (-not ($env:Path -split ";" | Where-Object { $_.TrimEnd("\").Equals($normalizedBinDir, [System.StringComparison]::OrdinalIgnoreCase) })) {
            $env:Path = ($env:Path.TrimEnd(";") + ";" + $BinDir)
        }
        Write-InstallerInfo ("Added " + $BinDir + " to User PATH (restart open terminals to pick up PATH).")
    }

    if ($Service) {
        if (-not (Test-Path $DataDir)) {
            New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
        }
        $legionExecutable = Join-Path $BinDir "legion.exe"
        $taskArguments = "--bind `"$Bind`" --data-dir `"$DataDir`""
        $action = New-ScheduledTaskAction -Execute $legionExecutable -Argument $taskArguments
        $trigger = New-ScheduledTaskTrigger -AtLogOn
        $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero)
        Register-ScheduledTask -TaskName $ScheduledTaskName -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
        Start-ScheduledTask -TaskName $ScheduledTaskName
        Write-InstallerInfo ("Registered and started scheduled task: " + $ScheduledTaskName)
        Start-Sleep -Seconds 1
        & $legionExecutable --status --bind $Bind --data-dir $DataDir
    }
    else {
        Write-InstallerInfo "Installation complete."
        if ($installServer) {
            $legionExecutable = Join-Path $BinDir "legion.exe"
            Write-InstallerInfo ("Start server: `"$legionExecutable`" --bind `"$Bind`" --data-dir `"$DataDir`"")
        }
    }
}
finally {
    if (Test-Path $tempDirectory) {
        Remove-Item -Recurse -Force $tempDirectory -ErrorAction SilentlyContinue
    }
}

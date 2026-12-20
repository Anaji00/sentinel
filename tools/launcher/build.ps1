# Build Sentinel.exe using Windows built-in .NET Framework 4.x csc.exe (zero third-party installs).
param(
    [string]$Output = ""
)

$ErrorActionPreference = "Stop"

$LauncherDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot = (Resolve-Path (Join-Path $LauncherDir "..\..")).Path
if ([string]::IsNullOrWhiteSpace($Output)) {
    $Output = Join-Path $RepoRoot "Sentinel.exe"
}

$Csc = "C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
if (-not (Test-Path $Csc)) {
    throw "Built-in .NET Framework compiler not found at $Csc"
}

$IconScript = Join-Path $LauncherDir "make_icon.py"
$IconPath = Join-Path $LauncherDir "sentinel.ico"
$SourcePath = Join-Path $LauncherDir "SentinelLauncher.cs"

Write-Host "Generating icon..."
python $IconScript $IconPath
if ($LASTEXITCODE -ne 0) {
    throw "Icon generation failed with exit code $LASTEXITCODE"
}

Write-Host "Compiling $Output ..."
& $Csc `
    /nologo `
    /optimize+ `
    /warnaserror+ `
    /target:winexe `
    /platform:anycpu `
    /win32icon:$IconPath `
    /reference:System.dll `
    /reference:System.Core.dll `
    /reference:System.Drawing.dll `
    /reference:System.Windows.Forms.dll `
    /out:$Output `
    $SourcePath

if ($LASTEXITCODE -ne 0) {
    throw "csc.exe failed with exit code $LASTEXITCODE"
}

$Info = Get-Item $Output
Write-Host ("Built {0} ({1:N0} bytes)" -f $Info.FullName, $Info.Length)

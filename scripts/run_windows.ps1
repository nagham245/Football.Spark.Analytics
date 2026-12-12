# Full pipeline on Windows. Stops at the first failing stage.
#   .\scripts\run_windows.ps1                 # Premier League only (default)
#   .\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1
#   .\scripts\run_windows.ps1 -SkipDownload   # raw JSON already in data\raw
param(
    [string[]]$Leagues = @("PL"),
    [switch]$SkipDownload,
    [switch]$Quick       # smaller xG hyper-parameter grid
)
$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot
. (Join-Path $PSScriptRoot "setup_env.ps1")
$py = $env:PYSPARK_PYTHON

$stages = @()
if (-not $SkipDownload) { $stages += ,(@("scripts/download_statsbomb.py", "--leagues") + $Leagues) }
$stages += ,(@("src/bronze.py", "--leagues") + $Leagues)
$stages += ,(@("src/clean.py", "--leagues") + $Leagues)
$stages += ,(@("src/analytics.py", "--leagues") + $Leagues)
$xg = @("src/xg_model.py", "--leagues") + $Leagues; if ($Quick) { $xg += "--quick" }
$stages += ,$xg
$stages += ,(@("src/player_roles.py", "--leagues") + $Leagues)

# Spark and Java write normal log lines to stderr. Windows PowerShell 5.1 turns stderr
# into errors, so judge each stage by its exit code instead.
$ErrorActionPreference = "Continue"
foreach ($s in $stages) {
    Write-Host "`n=== $($s -join ' ') ===" -ForegroundColor Cyan
    $t = Get-Date
    & $py @s 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { throw "Stage failed: $($s[0]) (exit $LASTEXITCODE)" }
    Write-Host ("done in {0:n0} s" -f ((Get-Date) - $t).TotalSeconds) -ForegroundColor Green
}
Write-Host "`nPipeline finished. Start the dashboard with:  streamlit run dashboard/app.py" -ForegroundColor Green

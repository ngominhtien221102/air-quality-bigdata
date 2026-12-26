<#
.SYNOPSIS
  Run the PM2.5 forecast model end to end on this machine, inside the team's Spark container.

.DESCRIPTION
  Steps, in this order (default: all of them):
    start  start aq-spark-master (docker compose --profile spark)
    numpy  install numpy for the Spark driver (pyspark.ml needs it)
    tests  run tests/ml/test_features.py
    fetch  download real hourly Open-Meteo data (CAMS air quality + weather) with the team's
           ingestion/fetch_openmeteo_asean.py into data/openmeteo/{aq,wx}
    prep   JSONL -> Parquet by country/year/month in data/ml/parquet (spark/jobs/ml/prep_openmeteo.py)
    train  train_pm25.py; model and meta.json in data/ml/models/<Version>
    score  score_pm25.py --dry-run: latest forecast per station, printed and saved to
           data/ml-runs/<run-id>/forecast.jsonl, not sent to Elasticsearch

  Spark runs in local mode inside aq-spark-master, so HDFS, Kafka and Elasticsearch are not needed.
  Logs: data/ml-runs/<run-id>/<step>.log and <step>.err.log; summary.txt has exit codes, seconds
  and the test metrics of the trained model. Everything under data/ is git-ignored.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1 -Steps start,numpy,tests,fetch

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1 -Steps train,score -TrainArgs "--targets logratio"
#>
param(
    [string]$Steps = "start,numpy,tests,fetch,prep,train,score",
    [string]$Start = "2024-01-01",
    [string]$End = "2024-12-31",
    [ValidateSet("vn", "asean", "all")][string]$Scope = "vn",
    [string]$Version = "",
    [int]$Cores = 4,
    [string]$DriverMemory = "2g",
    [string]$TrainArgs = "",
    [string]$Docker = "docker"
)
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
Set-Location $repo
$dockerExe = (Get-Command $Docker -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1).Source
if (-not $dockerExe) { throw "Docker CLI not found: install and start Docker Desktop first." }

$todo = @($Steps -split "[,\s]+" | Where-Object { $_ })
$known = @("start", "numpy", "tests", "fetch", "prep", "train", "score")
foreach ($s in $todo) { if ($known -notcontains $s) { throw "Unknown step '$s'. Steps: $($known -join ', ')" } }
$scoreVersion = $Version
if (-not $Version) {
    $Version = "local-" + (Get-Date -Format "yyyyMMdd-HHmm")
    $scoreVersion = if ($todo -contains "train") { $Version } else { "latest" }
}
$runId = Get-Date -Format "yyyyMMdd-HHmmss"
$runDir = Join-Path $repo "data\ml-runs\$runId"
New-Item -ItemType Directory -Force -Path $runDir | Out-Null
$summary = Join-Path $runDir "summary.txt"
"run $runId | steps $($todo -join ',') | $Start..$End | scope $Scope | version $Version | cores $Cores" |
    Set-Content -Path $summary -Encoding UTF8

$container = "aq-spark-master"
$parquet = "file:///opt/data/ml/parquet"
$models = "file:///opt/data/ml/models"
$submit = @("exec", "-u", "root", "-e", "HOME=/tmp", $container, "/opt/spark/bin/spark-submit",
            "--master", "local[$Cores]", "--driver-memory", $DriverMemory,
            "--conf", "spark.ui.showConsoleProgress=false")

function Get-Docker([string[]]$Arguments) {
    # quick query; never throws
    $o = [IO.Path]::GetTempFileName()
    $e = [IO.Path]::GetTempFileName()
    $p = Start-Process -FilePath $dockerExe -ArgumentList $Arguments -NoNewWindow -PassThru `
        -RedirectStandardOutput $o -RedirectStandardError $e
    $null = $p.Handle
    $p.WaitForExit()
    $r = @{ code = $p.ExitCode; out = (((Get-Content $o -Raw -ErrorAction SilentlyContinue) + "") +
                                       ((Get-Content $e -Raw -ErrorAction SilentlyContinue) + "")).Trim() }
    Remove-Item $o, $e -ErrorAction SilentlyContinue
    return $r
}

function Invoke-Step([string]$Name, [string[]]$Arguments, [switch]$ShowErr) {
    $out = Join-Path $runDir "$Name.log"
    $err = Join-Path $runDir "$Name.err.log"
    Write-Host ""
    Write-Host "==> [$Name] docker $($Arguments -join ' ')" -ForegroundColor Cyan
    $t0 = Get-Date
    $p = Start-Process -FilePath $dockerExe -ArgumentList $Arguments -NoNewWindow -PassThru `
        -RedirectStandardOutput $out -RedirectStandardError $err
    $null = $p.Handle
    $p.WaitForExit()
    $code = $p.ExitCode
    $sec = [int]((Get-Date) - $t0).TotalSeconds
    Add-Content -Path $summary -Value "$Name exit=$code seconds=$sec" -Encoding UTF8
    Get-Content $out -Tail 25 -ErrorAction SilentlyContinue | Write-Host
    if ($ShowErr -or $code -ne 0) {
        Get-Content $err -Tail 30 -ErrorAction SilentlyContinue | Write-Host -ForegroundColor Yellow
    }
    if ($code -ne 0) { throw "[$Name] failed with exit code $code after $sec s. Logs: $out and $err" }
    Write-Host "<== [$Name] ok in $sec s" -ForegroundColor Green
}

$info = Get-Docker @("info", "--format", "{{.ServerVersion}}")
if ($info.code -ne 0) { throw "Docker is not running: start Docker Desktop, wait until it says Running, then run this again." }
Write-Host "Docker $($info.out) | run $runId | logs in $runDir"

if ($todo -contains "start") {
    Invoke-Step "start" @("compose", "--profile", "spark", "up", "-d", "spark-master") -ShowErr
    $healthy = $false
    for ($i = 0; $i -lt 60; $i++) {
        $h = Get-Docker @("inspect", "-f", "{{.State.Health.Status}}", $container)
        if ($h.out -eq "healthy") { $healthy = $true; break }
        Start-Sleep -Seconds 3
    }
    if (-not $healthy) { throw "$container is not healthy after 3 minutes; check: docker logs $container" }
}

if ($todo -contains "numpy") {
    $r = Get-Docker @("exec", $container, "python3", "-c", "__import__('numpy')")
    if ($r.code -eq 0) {
        Write-Host "numpy is already installed in $container"
    } else {
        try {
            Invoke-Step "numpy" @("exec", "-u", "root", $container, "python3", "-m", "pip", "install",
                                  "--quiet", "--disable-pip-version-check", "numpy")
        } catch {
            Invoke-Step "numpy-apt" @("exec", "-u", "root", $container, "sh", "-c",
                                      '"apt-get update -qq && apt-get install -y -qq python3-numpy"')
        }
    }
}

if ($todo -contains "tests") {
    Invoke-Step "tests" @("exec", "-e", "HOME=/tmp", $container, "/opt/spark/bin/spark-submit",
                          "--master", "local[2]", "/opt/tests/ml/test_features.py") -ShowErr
}

if ($todo -contains "fetch") {
    $null = Get-Docker @("exec", "-u", "root", $container, "rm", "-rf", "/tmp/aqrepo")
    $null = Get-Docker @("exec", "-u", "root", $container, "mkdir", "-p", "/tmp/aqrepo")
    $r = Get-Docker @("cp", (Join-Path $repo "ingestion"), "${container}:/tmp/aqrepo/")
    if ($r.code -ne 0) { throw "docker cp of ingestion/ failed: $($r.out)" }
    Invoke-Step "fetch" @("exec", "-u", "root", "-w", "/tmp/aqrepo", $container, "python3",
                          "ingestion/fetch_openmeteo_asean.py", "--scope", $Scope, "--start", $Start,
                          "--end", $End, "--out-dir", "/opt/data/openmeteo")
}

if ($todo -contains "prep") {
    Invoke-Step "prep" ($submit + @("/opt/spark-jobs/ml/prep_openmeteo.py", "--in", "/opt/data/openmeteo",
                                     "--out", $parquet, "--start", $Start, "--end", $End))
}

if ($todo -contains "train") {
    $extra = @($TrainArgs -split "\s+" | Where-Object { $_ })
    Invoke-Step "train" ($submit + @("/opt/spark-jobs/ml/train_pm25.py", "--aq", "$parquet/aq",
                                      "--wx", "$parquet/wx", "--model-root", $models,
                                      "--version", $Version) + $extra)
    $metaPath = Join-Path $repo "data\ml\models\$Version\meta.json"
    if (Test-Path $metaPath) {
        $meta = Get-Content $metaPath -Raw | ConvertFrom-Json
        $rows = foreach ($p in $meta.horizons.PSObject.Properties) {
            $h = $p.Value
            $m = $h.metrics_test
            $name = if ($h.fallback) { "baseline/$($h.fallback)" } else { "$($h.model)/$($h.target)" }
            [pscustomobject]@{ horizon_h = [int]$p.Name; model = $name; mae = $m.mae;
                               persistence = $m.mae_persistence; same_hour = $m.mae_samehour;
                               coverage80 = $m.coverage80; brier = $m.brier_unhealthy }
        }
        $table = $rows | Sort-Object horizon_h | Format-Table -AutoSize | Out-String -Width 160
        Write-Host $table
        Add-Content -Path $summary -Value $table -Encoding UTF8
    }
}

if ($todo -contains "score") {
    Invoke-Step "score" ($submit + @("/opt/spark-jobs/ml/score_pm25.py", "--aq", "$parquet/aq",
                                      "--wx", "$parquet/wx", "--model-root", $models,
                                      "--version", $scoreVersion, "--dry-run",
                                      "--save-jsonl", "/opt/data/ml-runs/$runId/forecast.jsonl"))
}

Write-Host ""
Write-Host "Done. Summary: $summary" -ForegroundColor Green
Get-Content $summary | Write-Host

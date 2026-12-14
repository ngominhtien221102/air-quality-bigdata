# =============================================================================
# Readiness & Liveness Healthcheck (profile-aware) — Air Quality Big Data
# Cach chay:
#   .\scripts\healthcheck.ps1                     # Doc COMPOSE_PROFILES (shell env -> .env -> all)
#   .\scripts\healthcheck.ps1 -Profile kafka      # Chi kiem tra profile kafka
#   .\scripts\healthcheck.ps1 -Profile all -CheckDb  # Kiem tra them PostgreSQL (TLS + login + 4 bang)
# =============================================================================

param(
    [string]$Profile = "",
    [switch]$CheckDb,
    [int]$WaitSeconds = 0
)

$ErrorActionPreference = "SilentlyContinue"
$RootDir = Split-Path -Parent $PSScriptRoot
$EnvFile = Join-Path $RootDir ".env"
$script:HasFailure = $false

# Doc bien tu .env (shell env duoc uu tien cao hon, giong hanh vi Docker Compose)
$envVars = @{}
if (Test-Path $EnvFile) {
    Get-Content $EnvFile | Where-Object { $_ -match '^[A-Z0-9_]+=' } | ForEach-Object {
        $k, $v = $_ -split '=', 2
        $envVars[$k] = $v
    }
}
function Get-Cfg {
    param([string]$Key, [string]$Default = "")
    $fromShell = [System.Environment]::GetEnvironmentVariable($Key)
    if ($null -ne $fromShell -and $fromShell -ne "") { return $fromShell }
    if ($envVars.ContainsKey($Key) -and $envVars[$Key] -ne "") { return $envVars[$Key] }
    return $Default
}

$esPass = Get-Cfg "ELASTIC_PASSWORD" "changeme"

# Xac dinh danh sach profile (tu choi profile rong)
if ($PSBoundParameters.ContainsKey("Profile")) {
    $rawProfile = $Profile
} else {
    $rawProfile = Get-Cfg "COMPOSE_PROFILES" "all"
}
$selectedProfiles = @($rawProfile.Split(",") | ForEach-Object { $_.Trim().ToLower() } | Where-Object { $_ -ne "" })
if ($selectedProfiles.Count -eq 0) {
    Write-Host "ERROR: Danh sach profile rong! Hay truyen -Profile (vd: -Profile all) hoac dat COMPOSE_PROFILES." -ForegroundColor Red
    exit 1
}

$validProfiles = @("hdfs", "yarn", "kafka", "spark", "jupyter", "serving", "all")
foreach ($p in $selectedProfiles) {
    if ($validProfiles -notcontains $p) {
        Write-Host "ERROR: Profile khong hop le '$p'. Cac profile ho tro: $($validProfiles -join ', ')" -ForegroundColor Red
        exit 1
    }
}

$needHdfs    = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "hdfs") -or ($selectedProfiles -contains "yarn")
$needYarn    = ($selectedProfiles -contains "yarn")
$needKafka   = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "kafka")
$needSpark   = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "spark")
$needJupyter = ($selectedProfiles -contains "jupyter")
$needServing = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "serving")

Write-Host ("`n=== HEALTHCHECK (LIVENESS + READINESS) CHO PROFILE: [{0}] ===" -f ($selectedProfiles -join ", ")) -ForegroundColor Cyan

# 1. Kiem tra Docker Engine & Liveness cua container bat buoc (yeu cau running|healthy)
Write-Host "`n=== 1. LIVENESS: CONTAINER DOCKER BAT BUOC ===" -ForegroundColor Cyan
$dockerInfo = docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "  [FAIL] Docker Desktop chua duoc mo!" -ForegroundColor Red
    exit 1
}

$requiredContainers = @()
if ($needHdfs)    { $requiredContainers += @("aq-namenode", "aq-datanode") }
if ($needYarn)    { $requiredContainers += @("aq-resourcemanager", "aq-nodemanager", "aq-historyserver") }
if ($needKafka)   { $requiredContainers += @("aq-kafka", "aq-kafka-ui") }
if ($needSpark)   { $requiredContainers += @("aq-spark-master", "aq-spark-worker") }
if ($needJupyter) { $requiredContainers += @("aq-jupyter") }
if ($needServing) { $requiredContainers += @("aq-elasticsearch", "aq-kibana") }

$deadline = (Get-Date).AddSeconds([Math]::Max(0, $WaitSeconds))
do {
    $pending = @()
    foreach ($c in $requiredContainers) {
        $st = docker inspect -f "{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}" $c 2>$null
        if ($LASTEXITCODE -ne 0 -or $st -ne "running|healthy") { $pending += $c }
    }
    if ($pending.Count -eq 0 -or (Get-Date) -ge $deadline) { break }
    Start-Sleep -Seconds 3
} while ($true)

foreach ($c in $requiredContainers) {
    $state = docker inspect -f "{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}" $c 2>$null
    if ($LASTEXITCODE -eq 0 -and $state -eq "running|healthy") {
        Write-Host ("  [OK]   {0,-24} {1}" -f $c, $state) -ForegroundColor Green
    } else {
        $detail = if ($state) { $state } else { "chua tao / chua chay" }
        Write-Host ("  [FAIL] {0,-24} {1} (yeu cau running|healthy)" -f $c, $detail) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 1B. Init Containers bat buoc
$requiredInits = @()
if ($needKafka)   { $requiredInits += "aq-kafka-init" }
if ($needSpark)   { $requiredInits += "aq-spark-ivy-init" }
if ($needServing) { $requiredInits += "aq-es-init" }

if ($requiredInits.Count -gt 0) {
    Write-Host "`n=== 1B. INIT CONTAINERS BAT BUOC ===" -ForegroundColor Cyan
    foreach ($init in $requiredInits) {
        $initState = docker inspect -f "{{.State.Status}}:{{.State.ExitCode}}" $init 2>$null
        if ($LASTEXITCODE -eq 0 -and $initState -eq "exited:0") {
            Write-Host ("  [OK]   {0,-24} hoan thanh thanh cong (exit 0)" -f $init) -ForegroundColor Green
        } else {
            $detail = if ($initState) { $initState } else { "khong ton tai" }
            Write-Host ("  [FAIL] {0,-24} loi/chua xong ({1})" -f $init, $detail) -ForegroundColor Red
            $script:HasFailure = $true
        }
    }
}

# 2. Readiness: Kiem tra luong du lieu thuc te san sang
Write-Host "`n=== 2. READINESS: KIEM TRA LUONG DU LIEU SAN SANG ===" -ForegroundColor Cyan

function Invoke-LocalJson {
    param([string]$Url, [string]$User = "", [string]$Pass = "")
    $headers = @{}
    if ($User) {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes("${User}:${Pass}")
        $headers["Authorization"] = "Basic " + [Convert]::ToBase64String($bytes)
    }
    return Invoke-RestMethod -Uri $Url -Headers $headers -TimeoutSec 4
}

# 2.1 HDFS Readiness: Live DataNodes >= 1 & Safe Mode OFF
if ($needHdfs) {
    $safeMode = docker exec aq-namenode hdfs dfsadmin -safemode get 2>$null
    $report = docker exec aq-namenode hdfs dfsadmin -report 2>$null
    $liveMatch = ($report | Select-String -Pattern "Live datanodes \((\d+)\)")
    $liveCount = if ($liveMatch) { [int]$liveMatch.Matches[0].Groups[1].Value } else { 0 }
    if (($safeMode -match "Safe mode is OFF") -and ($liveCount -ge 1)) {
        Write-Host ("  [OK]   HDFS Readiness           Live DataNodes={0}, Safe mode=OFF" -f $liveCount) -ForegroundColor Green
    } else {
        Write-Host ("  [FAIL] HDFS Readiness           Live DataNodes={0}, SafeMode='{1}'" -f $liveCount, ($safeMode -join " ")) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 2.2 YARN Readiness (chi khi dung profile yarn)
if ($needYarn) {
    try {
        $yarnInfo = Invoke-LocalJson "http://127.0.0.1:8088/ws/v1/cluster/metrics"
        $activeNodes = [int]$yarnInfo.clusterMetrics.activeNodes
        if ($activeNodes -ge 1) {
            Write-Host ("  [OK]   YARN Readiness           Active NodeManagers={0}" -f $activeNodes) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] YARN Readiness           Active NodeManagers=0" -f $activeNodes) -ForegroundColor Red
            $script:HasFailure = $true
        }
    } catch {
        Write-Host ("  [FAIL] YARN Readiness           {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 2.3 Kafka Readiness: 3 topics dung so partition & tat ca partition co Leader
if ($needKafka) {
    $expectedTopics = @{ "raw.aq" = 3; "raw.wx" = 3; "alerts" = 1 }
    foreach ($t in $expectedTopics.Keys) {
        $exp = $expectedTopics[$t]
        $desc = docker exec aq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $t 2>$null
        if ($LASTEXITCODE -ne 0 -or -not $desc) {
            Write-Host ("  [FAIL] Kafka topic '{0}'      khong mo ta duoc topic" -f $t) -ForegroundColor Red
            $script:HasFailure = $true
            continue
        }
        $partLines = @($desc | Where-Object { $_ -match "^\s+Topic:\s+$([regex]::Escape($t))\s+Partition:\s+\d+" })
        $noLeader = @($partLines | Where-Object { $_ -match "Leader:\s+(-1|none)" })
        if ($partLines.Count -eq $exp -and $noLeader.Count -eq 0) {
            Write-Host ("  [OK]   Kafka topic '{0}'      partitions={1}/{2}, tat ca co Leader" -f $t, $partLines.Count, $exp) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] Kafka topic '{0}'      partitions={1}/{2}, missingLeader={3}" -f $t, $partLines.Count, $exp, $noLeader.Count) -ForegroundColor Red
            $script:HasFailure = $true
        }
    }
    try {
        $kui = Invoke-WebRequest -Uri "http://127.0.0.1:8085/actuator/health" -TimeoutSec 3 -UseBasicParsing
        Write-Host ("  [OK]   Kafka UI                 http://127.0.0.1:8085 (HTTP {0})" -f $kui.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] Kafka UI                 {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 2.4 Spark Readiness: Master JSON bao aliveworkers >= 1
if ($needSpark) {
    try {
        $sparkJson = Invoke-LocalJson "http://127.0.0.1:8080/json/"
        $alive = [int]$sparkJson.aliveworkers
        $cores = [int]$sparkJson.cores
        if ($alive -ge 1) {
            Write-Host ("  [OK]   Spark Readiness          aliveworkers={0}, totalCores={1}" -f $alive, $cores) -ForegroundColor Green
        } else {
            Write-Host "  [FAIL] Spark Readiness          aliveworkers=0 (Worker chua ket noi Master)" -ForegroundColor Red
            $script:HasFailure = $true
        }
    } catch {
        Write-Host ("  [FAIL] Spark Readiness          {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 2.5 Jupyter Readiness
if ($needJupyter) {
    try {
        $jup = Invoke-WebRequest -Uri "http://127.0.0.1:8888/api" -TimeoutSec 3 -UseBasicParsing
        Write-Host ("  [OK]   JupyterLab               http://127.0.0.1:8888 (HTTP {0})" -f $jup.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] JupyterLab               {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 2.6 Elasticsearch & Kibana Readiness: ES cluster status phai la green hoac yellow (FAIL neu red!)
if ($needServing) {
    try {
        $esHealth = Invoke-LocalJson "http://127.0.0.1:9200/_cluster/health" -User "elastic" -Pass $esPass
        $esStatus = $esHealth.status
        if ($esStatus -eq "green" -or $esStatus -eq "yellow") {
            Write-Host ("  [OK]   Elasticsearch Cluster    status={0}, nodes={1}" -f $esStatus, $esHealth.number_of_nodes) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] Elasticsearch Cluster    status={0} (khong chap nhan red)" -f $esStatus) -ForegroundColor Red
            $script:HasFailure = $true
        }
    } catch {
        Write-Host ("  [FAIL] Elasticsearch Cluster    {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }

    try {
        $kib = Invoke-WebRequest -Uri "http://127.0.0.1:5601/login" -TimeoutSec 4 -UseBasicParsing
        Write-Host ("  [OK]   Kibana UI                http://127.0.0.1:5601/login (HTTP {0})" -f $kib.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] Kibana UI                {0}" -f $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 3. Kiem tra PostgreSQL tich hop (chi chay khi truyen co -CheckDb: xac minh TLS + login + 4 bang)
if ($CheckDb) {
    Write-Host "`n=== 3. TICH HOP POSTGRESQL (TLS + LOGIN + SCHEMA) ===" -ForegroundColor Cyan
    $pgUri = Get-Cfg "PG_URI" ""
    if (-not $pgUri) {
        Write-Host "  [FAIL] Chua cau hinh PG_URI trong .env" -ForegroundColor Red
        $script:HasFailure = $true
    } else {
        $env:HC_PG_URI = $pgUri
        $pyCheck = @'
import os, sys, psycopg2
required = {"stations", "station_baseline", "alerts", "ingest_state"}
try:
    conn = psycopg2.connect(os.environ["HC_PG_URI"], connect_timeout=10)
    cur = conn.cursor()
    cur.execute("SELECT current_database(), current_user, pg_is_in_recovery();")
    db, usr, _ = cur.fetchone()
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public';")
    existing = {r[0] for r in cur.fetchall()}
    missing = sorted(required - existing)
    conn.close()
    if missing:
        print(f"FAIL|DB={db} User={usr} thieu bang: {', '.join(missing)}")
        sys.exit(2)
    print(f"OK|DB={db}, User={usr}, du 4 bang chuan")
except Exception as e:
    print(f"FAIL|{e}")
    sys.exit(1)
'@
        $res = $pyCheck | python - 2>&1
        if ($LASTEXITCODE -eq 0 -and ($res -match "^OK\|")) {
            Write-Host ("  [OK]   PostgreSQL Integration   {0}" -f ($res -replace "^OK\|", "")) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] PostgreSQL Integration   {0}" -f ($res -join " ")) -ForegroundColor Red
            $script:HasFailure = $true
        }
    }
}

Write-Host ""
if ($script:HasFailure) {
    Write-Host "HEALTHCHECK FAILED: Co it nhat 1 thanh phan khong dat Readiness/Liveness." -ForegroundColor Red
    exit 1
}
Write-Host "HEALTHCHECK PASSED." -ForegroundColor Green
exit 0

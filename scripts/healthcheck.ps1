# =============================================================================
# Healthcheck script (profile-aware) cho ha tang Air Quality Big Data
# Cach chay:
#   .\scripts\healthcheck.ps1                  # Doc COMPOSE_PROFILES tu .env (mac dinh: all)
#   .\scripts\healthcheck.ps1 -Profile kafka   # Chi kiem tra cac dich vu thuoc profile kafka
#   .\scripts\healthcheck.ps1 -Profile "hdfs,spark"
# Tra ve exit code 1 neu bat ky dich vu / init container bat buoc cua profile bi thieu hoac loi.
# =============================================================================

param(
    [string]$Profile = ""
)

$ErrorActionPreference = "SilentlyContinue"
$RootDir = Split-Path -Parent $PSScriptRoot
$EnvFile = Join-Path $RootDir ".env"
$script:HasFailure = $false

# Doc bien tu .env
$envVars = @{}
if (Test-Path $EnvFile) {
    Get-Content $EnvFile | Where-Object { $_ -match '^[A-Z0-9_]+=' } | ForEach-Object {
        $k, $v = $_ -split '=', 2
        $envVars[$k] = $v
    }
}

$esPass = if ($envVars["ELASTIC_PASSWORD"]) { $envVars["ELASTIC_PASSWORD"] } else { "changeme" }

# Xac dinh danh sach profile can kiem tra
if (-not $Profile) {
    $Profile = if ($envVars["COMPOSE_PROFILES"]) { $envVars["COMPOSE_PROFILES"] } else { "all" }
}
$selectedProfiles = $Profile.Split(",") | ForEach-Object { $_.Trim().ToLower() } | Where-Object { $_ }

$validProfiles = @("hdfs", "yarn", "kafka", "spark", "jupyter", "serving", "all")
foreach ($p in $selectedProfiles) {
    if ($validProfiles -notcontains $p) {
        Write-Host "ERROR: Profile khong hop le '$p'. Cac profile ho tro: $($validProfiles -join ', ')" -ForegroundColor Red
        exit 1
    }
}

# Mo rong profile thanh cac nhom bat buoc
$needHdfs     = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "hdfs") -or ($selectedProfiles -contains "yarn")
$needYarn     = ($selectedProfiles -contains "yarn")
$needKafka    = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "kafka")
$needSpark    = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "spark")
$needJupyter  = ($selectedProfiles -contains "jupyter")
$needServing  = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "serving")
$needPostgres = ($selectedProfiles -contains "all") -or ($selectedProfiles -contains "spark") -or ($selectedProfiles -contains "jupyter")

Write-Host ("`n=== HEALTHCHECK CHO PROFILE: [{0}] ===" -f ($selectedProfiles -join ", ")) -ForegroundColor Cyan

# 1. Kiem tra Docker Engine & Container bat buoc
Write-Host "`n=== 1. KIEM TRA CONTAINER DOCKER BAT BUOC ===" -ForegroundColor Cyan
$dockerInfo = docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "  [FAIL] Docker Desktop chua duoc mo! Hay mo Docker Desktop truoc khi chay." -ForegroundColor Red
    exit 1
}

$requiredContainers = @()
if ($needHdfs)    { $requiredContainers += @("aq-namenode", "aq-datanode") }
if ($needYarn)    { $requiredContainers += @("aq-resourcemanager", "aq-nodemanager", "aq-historyserver") }
if ($needKafka)   { $requiredContainers += @("aq-kafka", "aq-kafka-ui") }
if ($needSpark)   { $requiredContainers += @("aq-spark-master", "aq-spark-worker") }
if ($needJupyter) { $requiredContainers += @("aq-jupyter") }
if ($needServing) { $requiredContainers += @("aq-elasticsearch", "aq-kibana") }

foreach ($c in $requiredContainers) {
    $state = docker inspect -f "{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}" $c 2>$null
    if ($LASTEXITCODE -eq 0 -and ($state -eq "running|healthy" -or $state -eq "running|none")) {
        Write-Host ("  [OK]   {0,-24} {1}" -f $c, $state) -ForegroundColor Green
    } else {
        $detail = if ($state) { $state } else { "chua tao / chua chay" }
        Write-Host ("  [FAIL] {0,-24} {1}" -f $c, $detail) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

# 1B. Kiem tra Init Containers bat buoc
$requiredInits = @()
if ($needKafka)   { $requiredInits += "aq-kafka-init" }
if ($needServing) { $requiredInits += "aq-es-init" }

if ($requiredInits.Count -gt 0) {
    Write-Host "`n=== 1B. KIEM TRA BUOC KHOI TAO BAT BUOC (INIT CONTAINERS) ===" -ForegroundColor Cyan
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

# 2. Kiem tra HTTP Endpoints bat buoc
Write-Host "`n=== 2. KIEM TRA ENDPOINT LOCAL (HTTP) ===" -ForegroundColor Cyan

function Test-LocalPortOpen {
    param([int]$Port, [int]$TimeoutMs = 300)
    try {
        $client = New-Object System.Net.Sockets.TcpClient
        $iar = $client.BeginConnect("127.0.0.1", $Port, $null, $null)
        $wait = $iar.AsyncWaitHandle.WaitOne($TimeoutMs, $false)
        if ($wait -and $client.Connected) {
            $client.EndConnect($iar)
            $client.Close()
            return $true
        }
        $client.Close()
        return $false
    } catch {
        return $false
    }
}

function Test-HttpService {
    param(
        [string]$Name,
        [int]$Port,
        [string]$Path = "/",
        [string]$BasicAuthUser = "",
        [string]$BasicAuthPass = ""
    )
    $url = "http://127.0.0.1:${Port}${Path}"
    if (-not (Test-LocalPortOpen -Port $Port)) {
        Write-Host ("  [FAIL] {0,-24} http://localhost:{1}{2} (cong dang dong / chua chay)" -f $Name, $Port, $Path) -ForegroundColor Red
        $script:HasFailure = $true
        return
    }
    try {
        $headers = @{}
        if ($BasicAuthUser) {
            $pair = "${BasicAuthUser}:${BasicAuthPass}"
            $bytes = [System.Text.Encoding]::ASCII.GetBytes($pair)
            $headers["Authorization"] = "Basic " + [Convert]::ToBase64String($bytes)
        }
        $resp = Invoke-WebRequest -Uri $url -Headers $headers -TimeoutSec 3 -UseBasicParsing
        Write-Host ("  [OK]   {0,-24} http://localhost:{1}{2} (HTTP {3})" -f $Name, $Port, $Path, $resp.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] {0,-24} http://localhost:{1}{2} -> {3}" -f $Name, $Port, $Path, $_.Exception.Message) -ForegroundColor Red
        $script:HasFailure = $true
    }
}

if ($needHdfs)    { Test-HttpService -Name "HDFS NameNode UI"    -Port 9870 -Path "/" }
if ($needYarn)    {
    Test-HttpService -Name "YARN ResourceMgr UI" -Port 8088 -Path "/ws/v1/cluster/info"
    Test-HttpService -Name "YARN HistoryServer"  -Port 8188 -Path "/ws/v1/applicationhistory/about"
}
if ($needKafka)   { Test-HttpService -Name "Kafka UI"            -Port 8085 -Path "/actuator/health" }
if ($needSpark)   {
    Test-HttpService -Name "Spark Master UI"     -Port 8080 -Path "/"
    Test-HttpService -Name "Spark Worker UI"     -Port 8081 -Path "/"
}
if ($needJupyter) { Test-HttpService -Name "JupyterLab"          -Port 8888 -Path "/api" }
if ($needServing) {
    Test-HttpService -Name "Elasticsearch API"   -Port 9200 -Path "/_cluster/health" -BasicAuthUser "elastic" -BasicAuthPass $esPass
    Test-HttpService -Name "Kibana UI"           -Port 5601 -Path "/login"
}

# 3. Kiem tra PostgreSQL (chi bat buoc voi profile all / spark / jupyter)
if ($needPostgres) {
    Write-Host "`n=== 3. KIEM TRA POSTGRESQL (CLOUD) ===" -ForegroundColor Cyan
    $pgHost = $envVars["PG_HOST"]
    $pgPort = $envVars["PG_PORT"]
    if ($pgHost -and $pgPort) {
        $tcp = Test-NetConnection -ComputerName $pgHost -Port ([int]$pgPort) -WarningAction SilentlyContinue
        if ($tcp.TcpTestSucceeded) {
            Write-Host ("  [OK]   PostgreSQL TCP           {0}:{1}" -f $pgHost, $pgPort) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] PostgreSQL TCP           {0}:{1} (khong ket noi duoc / sai DNS)" -f $pgHost, $pgPort) -ForegroundColor Red
            $script:HasFailure = $true
        }
    } else {
        Write-Host "  [FAIL] Chua cau hinh PG_HOST / PG_PORT trong .env" -ForegroundColor Red
        $script:HasFailure = $true
    }
}

Write-Host ""
if ($script:HasFailure) {
    Write-Host "HEALTHCHECK FAILED: Co it nhat 1 dich vu bat buoc cua profile bi loi/thieu." -ForegroundColor Red
    exit 1
}
Write-Host "HEALTHCHECK PASSED." -ForegroundColor Green
exit 0

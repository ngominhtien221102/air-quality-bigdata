# =============================================================================
# Healthcheck script cho toan bo ha tang Air Quality Big Data
# Chay: .\scripts\healthcheck.ps1
# Tra ve exit code 1 neu bat ky init container bat buoc, HTTP endpoint dang bat,
# hoac ket noi PostgreSQL bi loi.
# =============================================================================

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

Write-Host "`n=== 1. TRANG THAI CONTAINER DOCKER ===" -ForegroundColor Cyan
$dockerInfo = docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "  [FAIL] Docker Desktop chua duoc mo! Hay mo Docker Desktop truoc khi chay." -ForegroundColor Red
    $script:HasFailure = $true
} else {
    $containers = docker ps -a --filter "name=^aq-" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
    if ($containers) {
        $containers
    } else {
        Write-Host "  Chua co container aq-* nao dang chay." -ForegroundColor Yellow
    }

    Write-Host "`n=== 1B. KIEM TRA BUOC KHOI TAO BAT BUOC (INIT CONTAINERS) ===" -ForegroundColor Cyan
    $initPairs = @(
        @{ Parent = "aq-kafka";         Init = "aq-kafka-init" },
        @{ Parent = "aq-elasticsearch"; Init = "aq-es-init" }
    )
    foreach ($pair in $initPairs) {
        $parentState = docker inspect -f "{{.State.Status}}" $pair.Parent 2>$null
        if ($LASTEXITCODE -eq 0 -and $parentState -eq "running") {
            $initState = docker inspect -f "{{.State.Status}}:{{.State.ExitCode}}" $pair.Init 2>$null
            if ($LASTEXITCODE -eq 0 -and $initState -eq "exited:0") {
                Write-Host ("  [OK]   {0,-24} hoan thanh thanh cong (exit 0)" -f $pair.Init) -ForegroundColor Green
            } else {
                $detail = if ($initState) { $initState } else { "khong ton tai" }
                Write-Host ("  [FAIL] {0,-24} loi/chua xong ({1})" -f $pair.Init, $detail) -ForegroundColor Red
                $script:HasFailure = $true
            }
        } else {
            Write-Host ("  [OFF]  {0,-24} (dich vu goc {1} chua bat)" -f $pair.Init, $pair.Parent) -ForegroundColor DarkGray
        }
    }
}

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
        Write-Host ("  [OFF]  {0,-24} http://localhost:{1}{2} (chua bat)" -f $Name, $Port, $Path) -ForegroundColor DarkGray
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

Test-HttpService -Name "HDFS NameNode UI"    -Port 9870 -Path "/"
Test-HttpService -Name "YARN ResourceMgr UI" -Port 8088 -Path "/ws/v1/cluster/info"
Test-HttpService -Name "YARN HistoryServer"  -Port 8188 -Path "/ws/v1/applicationhistory/about"
Test-HttpService -Name "Kafka UI"            -Port 8085 -Path "/actuator/health"
Test-HttpService -Name "Spark Master UI"     -Port 8080 -Path "/"
Test-HttpService -Name "Spark Worker UI"     -Port 8081 -Path "/"
Test-HttpService -Name "JupyterLab"          -Port 8888 -Path "/api"
Test-HttpService -Name "Elasticsearch API"   -Port 9200 -Path "/_cluster/health" -BasicAuthUser "elastic" -BasicAuthPass $esPass
Test-HttpService -Name "Kibana UI"           -Port 5601 -Path "/login"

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
    Write-Host "  [SKIP] Chua cau hinh PG_HOST / PG_PORT trong .env" -ForegroundColor Yellow
}

Write-Host ""
if ($script:HasFailure) {
    Write-Host "HEALTHCHECK FAILED: Co it nhat 1 thanh phan bi loi." -ForegroundColor Red
    exit 1
}
Write-Host "HEALTHCHECK PASSED." -ForegroundColor Green
exit 0

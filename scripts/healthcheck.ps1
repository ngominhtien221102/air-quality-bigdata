# =============================================================================
# Healthcheck script cho toan bo ha tang Air Quality Big Data
# Chay: .\scripts\healthcheck.ps1
# =============================================================================

$ErrorActionPreference = "SilentlyContinue"
$RootDir = Split-Path -Parent $PSScriptRoot
$EnvFile = Join-Path $RootDir ".env"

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
    Write-Host "  [WARN] Docker Desktop chua duoc mo! Hay mo Docker Desktop truoc khi chay." -ForegroundColor Yellow
} else {
    $containers = docker ps -a --filter "name=^aq-" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
    if ($containers) {
        $containers
    } else {
        Write-Host "  Chua co container aq-* nao dang chay." -ForegroundColor Yellow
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

Write-Host "`n=== 3. KIEM TRA POSTGRESQL (AIVEN CLOUD) ===" -ForegroundColor Cyan
$pgHost = $envVars["PG_HOST"]
$pgPort = $envVars["PG_PORT"]
if ($pgHost -and $pgPort) {
    $tcp = Test-NetConnection -ComputerName $pgHost -Port ([int]$pgPort) -WarningAction SilentlyContinue
    if ($tcp.TcpTestSucceeded) {
        Write-Host ("  [OK]   PostgreSQL TCP           {0}:{1}" -f $pgHost, $pgPort) -ForegroundColor Green
    } else {
        Write-Host ("  [FAIL] PostgreSQL TCP           {0}:{1} (khong ket noi duoc / sai DNS)" -f $pgHost, $pgPort) -ForegroundColor Red
    }
} else {
    Write-Host "  [SKIP] Chua cau hinh PG_HOST / PG_PORT trong .env" -ForegroundColor Yellow
}

Write-Host ""

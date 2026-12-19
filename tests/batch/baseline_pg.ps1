param([Parameter(Mandatory)][string]$Csv, [string]$Docker="docker")
$ErrorActionPreference = "Stop"
$name = "baseline-$([guid]::NewGuid())"
function Invoke-TestDocker {
    & $Docker @args
    if ($LASTEXITCODE) { throw "Docker command failed" }
}
function Invoke-TestSql([string]$Query) {
    Invoke-TestDocker exec $name psql -X -U postgres -v ON_ERROR_STOP=1 -Atc $Query
}
function Invoke-TestLoad {
    Invoke-TestDocker exec -w /tmp $name psql -X -U postgres -f upsert.sql
}
Invoke-TestDocker run --rm -d --network none --name $name -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16-alpine
try {
    Invoke-TestDocker cp sql/init_tables.sql "${name}:/tmp/init.sql"
    Invoke-TestDocker cp spark/jobs/batch/baseline_upsert.sql "${name}:/tmp/upsert.sql"
    Invoke-TestDocker cp $Csv "${name}:/tmp/baseline.csv"
    Invoke-TestDocker exec $name sh -c 'echo 2024-01-01,2024-02-01,, > /tmp/scope.csv; head -1 /tmp/baseline.csv > /tmp/previous.csv'
    for ($i=0; $i -lt 60; $i++) {
        & $Docker exec $name sh -c 'grep -qx postgres /proc/1/comm && pg_isready -q -U postgres'
        if (!$LASTEXITCODE) { break }
        Start-Sleep -Seconds 1
    }
    if ($i -eq 60) { throw "PostgreSQL startup timeout" }
    Invoke-TestDocker exec $name psql -X -U postgres -q -v ON_ERROR_STOP=1 -f /tmp/init.sql
    Invoke-TestLoad
    $check = "select count(*),sum(sample_count),count(*) filter(where sample_count>=30 and std_pm25>=1) from station_baseline"
    if ((Invoke-TestSql $check) -ne "48|803|24") { throw "initial load" }
    Invoke-TestSql "update station_baseline set sample_count=1, updated_at='2000-01-01' where hour_of_day=0"
    Invoke-TestDocker exec $name sh -c 'echo 2024-01-01,2024-02-01,2024-01-01,2024-02-01 > /tmp/scope.csv'
    Invoke-TestSql "\copy station_baseline to '/tmp/previous.csv' csv header"
    Invoke-TestLoad
    Invoke-TestDocker exec $name cp /tmp/baseline.csv /tmp/previous.csv
    Invoke-TestLoad
    $result = Invoke-TestSql $check
    if ($result -ne "48|803|24") { throw "replay" }
    Invoke-TestSql "update station_baseline set updated_at='2100-01-01', sample_count=99 where hour_of_day=0"
    Invoke-TestSql "\copy station_baseline to '/tmp/previous.csv' csv header"
    & $Docker exec -w /tmp $name psql -X -U postgres -f upsert.sql
    if (!$LASTEXITCODE) { throw "accepted stale snapshot" }
    if ((Invoke-TestSql "select count(*) from station_baseline where sample_count=99") -ne "2") { throw "stale write" }
    Write-Output "PASS isolated PostgreSQL rows|samples|eligible $result, update, replay, stale write guard"
} finally {
    Invoke-TestDocker stop -t 5 $name
}

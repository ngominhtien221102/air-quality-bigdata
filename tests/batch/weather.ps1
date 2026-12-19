param(
    [string]$WeatherDir = "data/openmeteo/wx",
    [string]$Docker = "docker",
    [string]$Sandbox,
    [string]$Country = "VN",
    [string]$Period,
    [string[]]$Stations,
    [switch]$AllowShrink
)
$ErrorActionPreference = "Stop"
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$id = [guid]::NewGuid().ToString()
$zip = Join-Path $env:TEMP "wx-code-$id.zip"
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write('ingestion/'+n) for n in ('__init__.py','normalizer.py','stations_catalog.py')]; [z.write('spark/jobs/batch/'+n,n) for n in ('job.py','weather_core.py','weather_job.py')]; z.close()" $zip
if ($LASTEXITCODE) { throw "Packaging failed" }
& $Docker cp $zip "aq-spark-master:/tmp/wx-code-$id.zip"
if ($LASTEXITCODE) { throw "Code copy failed" }
if ($Sandbox) {
    if (!$Period -or !$Stations) { throw "Period and station inventory required" }
    $main = "/opt/spark-jobs/batch/weather_job.py"
    $extra = @("--sandbox",$Sandbox,"--country",$Country,"--period",$Period,"--stations") + $Stations
    if ($AllowShrink) { $extra += "--allow-shrink" }
} else {
    $main = "/opt/tests/batch/weather_spark.py"
    $extra = @($id)
    $sample = Join-Path $env:TEMP "$id.zip"
    python -c "import pathlib,sys,zipfile; p=pathlib.Path(sys.argv[1]); files=[p/('VN_VN-'+s+'-001_2024-01-01_2024-03-31.jsonl') for s in ('HN','DN','HCM','CT','HP')]; z=zipfile.ZipFile(sys.argv[2],'w'); [z.write(f,f.name) for f in files]; z.close()" $WeatherDir $sample
    if ($LASTEXITCODE) { throw "Five cached weather files required" }
    & $Docker cp $sample "aq-spark-master:/tmp/$id.zip"
    if ($LASTEXITCODE) { throw "Data copy failed" }
}
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g --py-files "/tmp/wx-code-$id.zip" $main @extra
if ($LASTEXITCODE) { throw "Weather run failed" }

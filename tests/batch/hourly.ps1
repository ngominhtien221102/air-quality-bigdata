param([string]$Docker="docker", [switch]$KeepDemo, [string]$InputPath)
$ErrorActionPreference="Stop"
$jobs="/opt/spark-jobs"
& $Docker exec -e PYTHONPATH=$jobs aq-spark-master python3 "$jobs/batch/hourly_es.py"
if ($LASTEXITCODE) { throw "ES preflight failed" }
$state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2 -or $state.memory -lt 1024) { throw "Spark busy" }
Write-Output "Spark workers=$($state.aliveworkers) cores=$($state.cores) used=$($state.coresused) memory_MiB=$($state.memory)"
$id=[guid]::NewGuid().ToString()
$zip=Join-Path $env:TEMP "hourly-$id.zip"
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write('ingestion/'+n) for n in ('__init__.py','normalizer.py')]; z.write('spark/jobs/es_sink.py','es_sink.py'); [z.write('spark/jobs/batch/'+n,n) for n in ('hourly.py','hourly_document.py','hourly_es.py','hourly_job.py')]; z.close()" $zip
if ($LASTEXITCODE) { throw "Packaging failed" }
& $Docker cp $zip "aq-spark-master:/tmp/hourly-$id.zip"
if ($LASTEXITCODE) { throw "Copy failed" }
$main="/opt/tests/batch/hourly_integration.py"
$extra=@()
if ($InputPath) {
    $main="$jobs/batch/hourly_job.py"
    $extra += $InputPath
}
if ($KeepDemo) { $extra += "--keep-demo" }
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g --py-files "/tmp/hourly-$id.zip" $main @extra
if ($LASTEXITCODE) { throw "Hourly run failed" }

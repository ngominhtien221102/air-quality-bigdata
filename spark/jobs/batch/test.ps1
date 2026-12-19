param([string]$Sample, [string]$Docker = "docker")
$ErrorActionPreference = "Stop"
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$id = [guid]::NewGuid()
$zip = Join-Path $env:TEMP "batch-$id.zip"
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write('ingestion/'+n) for n in ('__init__.py','normalizer.py','stations_catalog.py')]; z.write('spark/jobs/batch/job.py','job.py'); z.close()" $zip
if ($LASTEXITCODE) { throw "zip" }
& $Docker cp $zip "aq-spark-master:/tmp/$id.zip"
if ($LASTEXITCODE) { throw "copy" }
$extra = @()
if ($Sample) {
    & $Docker cp $Sample "aq-spark-master:/tmp/$id-sample.zip"
    if ($LASTEXITCODE) { throw "sample" }
    $extra += "/tmp/$id-sample.zip"
}
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "/tmp/$id.zip" /opt/tests/batch/integration.py @extra
if ($LASTEXITCODE) { throw "ETL failed" }

param([string]$Sample,[string]$Docker="docker")
$ErrorActionPreference="Stop"
$state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$id=[guid]::NewGuid().ToString()
$zip=Join-Path $env:TEMP "$id-code.zip"
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write('ingestion/'+n) for n in ('__init__.py','normalizer.py','stations_catalog.py')]; [z.write('spark/jobs/batch/'+n,n) for n in ('job.py','baseline.py')]; z.close()" $zip
if ($LASTEXITCODE) { throw "zip" }
& $Docker cp $zip "aq-spark-master:/tmp/$id-code.zip"
if ($LASTEXITCODE) { throw "code" }
& $Docker cp $Sample "aq-spark-master:/tmp/$id.zip"
if ($LASTEXITCODE) { throw "data" }
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "/tmp/$id-code.zip" /opt/tests/batch/quarter.py $id
if ($LASTEXITCODE) { throw "Spark failed" }

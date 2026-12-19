param([Parameter(Mandatory)][string]$Sandbox,[string]$Docker="docker")
if ($Sandbox -notmatch '^[a-z0-9_-]+$') { throw "Invalid sandbox" }
$state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$id="export-$([guid]::NewGuid())"
$jobs="/opt/spark-jobs/batch"
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "$jobs/baseline.py,$jobs/baseline_scope.py,$jobs/publish_baseline.py" /opt/tests/batch/publication.py $Sandbox "/tmp/$id"
if ($LASTEXITCODE) { throw "Publication failed" }
& $Docker cp "aq-spark-master:/tmp/$id" "$env:TEMP\$id"
if ($LASTEXITCODE) { throw "Export failed" }
Write-Output $id

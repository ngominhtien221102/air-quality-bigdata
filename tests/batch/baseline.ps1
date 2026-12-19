param([string]$Docker="docker", [string]$Master="hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq")
$ErrorActionPreference = "Stop"
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$file = "baseline-$([guid]::NewGuid()).csv"
& $Docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files /opt/spark-jobs/batch/baseline.py /opt/tests/batch/baseline_spark.py $Master $file
if ($LASTEXITCODE) { throw "baseline failed" }
& $Docker cp "aq-spark-master:/tmp/$file" "$env:TEMP\$file"
if ($LASTEXITCODE) { throw "export failed" }
Write-Output $file

Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force "backup/logs" | Out-Null
$log = "backup\logs\" + (Get-Date -Format "yyyy-MM-dd_HHmm") + ".log"

cmd /c "python backup\backup.py run >> $log 2>&1"
$code = $LASTEXITCODE
if ($code -eq 0 -and (Get-Date).DayOfWeek -eq "Sunday") {
    cmd /c "python backup\backup.py drill >> $log 2>&1"
    $code = $LASTEXITCODE
}
Get-ChildItem "backup/logs" -Filter "*.log" | Where-Object { $_.LastWriteTime -lt (Get-Date).AddDays(-30) } | Remove-Item
exit $code

# Register the daily backup in Windows Task Scheduler. Run once:
#   powershell -ExecutionPolicy Bypass -File backup\register-schedule.ps1 -At 20:00
# Remove it again:
#   Unregister-ScheduledTask -TaskName "AirQuality backup"
param([string]$At = "20:00")
$ErrorActionPreference = "Stop"
$script = Join-Path $PSScriptRoot "run-daily.ps1"
$action = New-ScheduledTaskAction -Execute "powershell.exe" `
    -Argument "-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$script`""
$trigger = New-ScheduledTaskTrigger -Daily -At $At
# If the laptop was off or asleep at that time, the backup starts when it is back.
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Hours 3)
Register-ScheduledTask -TaskName "AirQuality backup" -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Write-Host "Backup scheduled daily at $At. Docker Desktop and the stack must be running at that time."

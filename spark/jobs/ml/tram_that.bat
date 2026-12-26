@echo off
rem Bam dup de cham model o tram do that: tai so do OpenAQ nam 2024 o Viet Nam, hoc, thi, in bang diem.
rem Can Internet, khong can Docker. Cac cot nghia la gi: xem dau file real_stations.py.
setlocal
set "VIEC=real_stations.py"
call "%~dp0du_bao.bat" %*
if errorlevel 1 exit /b 1
echo.
echo Bang diem nam trong data\ml\real_stations\SUMMARY.md
pause

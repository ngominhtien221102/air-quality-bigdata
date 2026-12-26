@echo off
rem Bam dup de du bao PM2.5 cho 24 gio toi va mo trang ket qua. Can Internet, khong can Docker.
rem Chu khong dau vi cua so lenh doc file .bat khong on dinh voi tieng Viet co dau.
setlocal
cd /d "%~dp0..\..\.."
set "PYTHONUTF8=1"
set "VENV=data\ml\venv"

set "PY="
call :thu py -3.13
call :thu py -3.12
call :thu py -3.11
call :thu python
if defined PY goto :cai
echo Chua thay Python 3.10 den 3.14 ban 64-bit tren may nay.
echo Tai o https://www.python.org/downloads/windows/, khi cai tich o "Add python.exe to PATH", roi bam dup lai file nay.
goto :xong

:cai
if exist "%VENV%\da_cai.txt" goto :chay
echo Lan dau: cai thu vien vao %VENV%, mat vai phut...
if not exist "%VENV%\Scripts\python.exe" %PY% -m venv "%VENV%"
if errorlevel 1 goto :loi
"%VENV%\Scripts\python.exe" -m pip install --disable-pip-version-check -r spark\jobs\ml\requirements.txt
if errorlevel 1 goto :loi
echo ok> "%VENV%\da_cai.txt"

:chay
if not defined VIEC set "VIEC=forecast_live.py --once --local --open"
"%VENV%\Scripts\python.exe" spark\jobs\ml\%VIEC% %*
if not errorlevel 1 exit /b 0
echo.
echo Chua chay xong. Neu loi noi toi mang hoac Open-Meteo thi kiem tra Internet roi bam dup lai file nay.
goto :xong

:loi
echo.
echo Cai thu vien chua xong. Kiem tra Internet roi bam dup lai file nay.
:xong
pause
exit /b 1

rem ---- nhan mot lenh Python, chi nhan ban 64-bit tu 3.10 den 3.14
:thu
if defined PY exit /b 0
%* -c "import sys; sys.exit(not ((3, 10) <= sys.version_info[:2] <= (3, 14) and sys.maxsize > 2**32))" >nul 2>nul
if not errorlevel 1 set "PY=%*"
exit /b 0

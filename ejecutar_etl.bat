@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PYTHONIOENCODING=utf-8
if not exist logs mkdir logs
set LOG=logs\etl.txt
.venv\Scripts\python.exe etl\medir.py > %LOG% 2>&1 || goto error
type %LOG%
echo.
echo === ETL OK ===
pause
exit /b 0
:error
type %LOG%
echo.
echo === HA FALLADO, avisa a Claude ===
pause
exit /b 1

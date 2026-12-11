@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title Stock Pipeline Stop

echo Stopping the Finnhub producer...
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*kafka_producer_finnhub.py*' -and $_.ProcessId -ne $PID } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"

echo Stopping the containers. Data in S3 and the Kafka and Postgres volumes is kept...
docker compose stop

echo.
echo Done. Run start.bat to start everything again.
pause

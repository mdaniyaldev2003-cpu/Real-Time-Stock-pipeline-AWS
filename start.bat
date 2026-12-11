@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title Stock Pipeline Launcher

echo ============================================================
echo   Real-Time Stock Data Pipeline - one click start
echo ============================================================
echo.

rem ---------- 1. Docker Desktop ----------
docker info >nul 2>&1
if not errorlevel 1 goto docker_ready

echo [1/7] Docker is not running. Starting Docker Desktop...
set "DOCKER_EXE=%ProgramFiles%\Docker\Docker\Docker Desktop.exe"
if not exist "%DOCKER_EXE%" goto no_docker
start "" "%DOCKER_EXE%"
set /a dtries=0

:wait_docker
timeout /t 5 /nobreak >nul
docker info >nul 2>&1
if not errorlevel 1 goto docker_ready
set /a dtries+=1
if %dtries% lss 48 goto wait_docker
echo [!] Docker did not become ready within 4 minutes.
goto fail

:no_docker
echo [!] Docker Desktop was not found. Install it or start it manually, then run this file again.
goto fail

:docker_ready
echo [1/7] Docker is running.

rem ---------- 2. Config check ----------
if exist ".env" goto env_ok
echo [!] .env file not found. Copy .env.example to .env and set FINNHUB_API_KEY.
goto fail

:env_ok
echo [2/7] .env found.

rem ---------- 3. AWS SDK jar (one time, resumable download) ----------
set "JAR=spark_jobs\jars\aws-java-sdk-bundle-1.12.262.jar"
set "JAR_URL=https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
if exist "%JAR%" goto jar_ok
echo [3/7] Downloading the AWS SDK jar, about 270 MB, one time only...
if not exist "spark_jobs\jars" mkdir "spark_jobs\jars"
set /a jtries=0

:jar_retry
curl.exe -L -C - --retry 10 --retry-delay 5 --retry-all-errors -o "%JAR%.part" "%JAR_URL%"
if not errorlevel 1 goto jar_done
set /a jtries+=1
if %jtries% lss 5 goto jar_retry
echo [!] Jar download failed. Run this file again, it will resume where it stopped.
goto fail

:jar_done
move /y "%JAR%.part" "%JAR%" >nul

:jar_ok
echo [3/7] AWS SDK jar is ready.

rem ---------- 4. Python environment for the producer ----------
if exist ".venv\Scripts\python.exe" goto venv_ok
echo [4/7] Creating a Python virtual environment for the producer...
python -m venv .venv
if errorlevel 1 goto no_python
".venv\Scripts\python.exe" -m pip install --quiet kafka-python requests python-dotenv
if errorlevel 1 goto fail
goto venv_ok

:no_python
echo [!] Python was not found. Install Python 3 and run this file again.
goto fail

:venv_ok
echo [4/7] Python environment is ready.

rem ---------- 5. Containers ----------
echo [5/7] Starting containers: Kafka, Postgres, Airflow...
docker compose up -d
if errorlevel 1 goto fail

rem ---------- 6. Wait for Airflow ----------
echo [6/7] Waiting for the Airflow UI, this can take 1 to 2 minutes...
set /a atries=0

:wait_airflow
curl.exe -s -f -o nul http://localhost:8090/health
if not errorlevel 1 goto airflow_ready
set /a atries+=1
if %atries% geq 72 goto airflow_timeout
timeout /t 5 /nobreak >nul
goto wait_airflow

:airflow_timeout
echo [!] Airflow did not respond in time. Check the containers with: docker compose ps
goto fail

:airflow_ready
echo [6/7] Airflow UI is up.

rem ---------- 7. Producer and DAG ----------
echo [7/7] Starting the Finnhub producer in its own window...
set "KAFKA_BOOTSTRAP_SERVERS=localhost:9094"
start "Finnhub Producer" /D "%CD%" cmd /k ".venv\Scripts\python.exe producers\kafka_producer_finnhub.py"
echo Waiting 45 seconds so the producer can publish fresh quotes...
timeout /t 45 /nobreak >nul

echo Triggering the DAG stock_pipeline_aws...
set /a utries=0

:unpause_retry
docker compose exec -T airflow-scheduler airflow dags unpause stock_pipeline_aws >nul 2>&1
if not errorlevel 1 goto unpaused
set /a utries+=1
if %utries% geq 12 goto dag_fail
timeout /t 10 /nobreak >nul
goto unpause_retry

:dag_fail
echo [!] Could not start the DAG stock_pipeline_aws. Open http://localhost:8090 and check for DAG import errors.
goto fail

:unpaused
docker compose exec -T airflow-scheduler airflow dags trigger stock_pipeline_aws >nul 2>&1
if errorlevel 1 goto dag_fail

echo.
echo ============================================================
echo   Pipeline started.
echo   Airflow UI : http://localhost:8090   login: airflow / airflow
echo   The DAG takes a few minutes. Watch the Grid view for green tasks.
echo   Keep the "Finnhub Producer" window open to keep streaming data.
echo   Run stop.bat when you are finished.
echo ============================================================
start "" http://localhost:8090
pause
exit /b 0

:fail
echo.
echo Start-up failed. Fix the problem shown above and run start.bat again.
pause
exit /b 1

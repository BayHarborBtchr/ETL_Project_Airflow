@echo off
setlocal enabledelayedexpansion

echo === Setup ETL Project Airflow ===
echo Sistema detectado: Windows

REM ==========================================
REM 1. VERIFICAR DOCKER
REM ==========================================
docker --version > nul 2>&1
if %errorlevel% neq 0 (
    echo Docker no encontrado.
    echo Instala Docker Desktop desde: https://www.docker.com/products/docker-desktop/
    echo Asegurate de habilitar WSL2 durante la instalacion.
    pause
    exit /b 1
) else (
    echo Docker encontrado.
)

REM Verificar que Docker Desktop este corriendo
docker info > nul 2>&1
if %errorlevel% neq 0 (
    echo Docker Desktop no esta corriendo.
    echo Abre Docker Desktop y espera a que inicie completamente, luego vuelve a ejecutar este script.
    pause
    exit /b 1
)

REM Verificar Docker Compose
docker compose version > nul 2>&1
if %errorlevel% neq 0 (
    echo Docker Compose no encontrado.
    echo Asegurate de tener Docker Desktop actualizado, incluye Compose por defecto.
    pause
    exit /b 1
) else (
    echo Docker Compose encontrado.
)

REM ==========================================
REM 2. CREAR DIRECTORIOS
REM ==========================================
if not exist "covid_pipeline_data" (
    mkdir covid_pipeline_data
    echo Directorio covid_pipeline_data creado.
)

if not exist "dags" (
    mkdir dags
    echo Directorio dags creado.
)

REM ==========================================
REM 3. RENOMBRAR DAG SI NO TIENE EXTENSION .py
REM ==========================================
if exist "dags\Airflow_ETL_dag" (
    if not exist "dags\Airflow_ETL_dag.py" (
        rename "dags\Airflow_ETL_dag" "Airflow_ETL_dag.py"
        echo DAG renombrado a .py
    )
)

REM ==========================================
REM 4. LEVANTAR SERVICIOS
REM ==========================================
echo Bajando servicios existentes...
docker compose down

echo Levantando servicios...
docker compose up -d

if %errorlevel% neq 0 (
    echo Error al levantar los servicios. Revisa el docker-compose.yml.
    pause
    exit /b 1
)

REM ==========================================
REM 5. ESPERAR A QUE KAFKA LEVANTE
REM ==========================================
echo Esperando que Kafka levante...
:wait_kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list > nul 2>&1
if %errorlevel% neq 0 (
    echo   Kafka no esta listo, esperando 5s...
    timeout /t 5 /nobreak > nul
    goto wait_kafka
)
echo Kafka listo.

REM ==========================================
REM 6. RESETEAR OFFSET DEL CONSUMER
REM ==========================================
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 ^
    --group streamlit-dashboard-group ^
    --reset-offsets --to-earliest ^
    --topic covid_metrics_stream --execute > nul 2>&1

echo.
echo === Setup completo ===
echo Airflow:   http://localhost:8080  (admin/admin)
echo Streamlit: http://localhost:8501
echo.
echo Para ejecutar el pipeline:
echo   docker exec -it airflow_webserver airflow dags trigger covid_modular_pipeline
echo.
pause

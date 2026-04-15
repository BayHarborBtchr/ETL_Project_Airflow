from datetime import datetime
import os
import requests
import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator


# =========================
# CONFIGURACIÓN GENERAL
# =========================
BASE_DIR = os.path.expanduser("~/WS/covid_pipeline/data")
os.makedirs(BASE_DIR, exist_ok=True)

CSV_INPUT = os.path.join(BASE_DIR, "merged_covid.csv")

API_RAW_JSON = os.path.join(BASE_DIR, "ecuador_historical_raw.json")
API_CLEAN_CSV = os.path.join(BASE_DIR, "ecuador_historical_clean.csv")

CSV_STAGE = os.path.join(BASE_DIR, "csv_stage.csv")
API_STAGE = os.path.join(BASE_DIR, "api_stage.csv")

FINAL_MERGED = os.path.join(BASE_DIR, "final_merged.csv")


# =========================
# FUNCIONES
# =========================
def read_csv():
    df = pd.read_csv(CSV_INPUT)
    print("CSV leído correctamente")
    print(df.head())
    print(df.columns.tolist())


def extract_api():
    url = "https://disease.sh/v3/covid-19/historical/Ecuador?lastdays=all"
    response = requests.get(url, timeout=30)
    response.raise_for_status()

    data = response.json()

    import json
    with open(API_RAW_JSON, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=4)

    print("JSON de la API guardado correctamente")


def transform_csv():
    df = pd.read_csv(CSV_INPUT)

    df.columns = [col.lower().strip() for col in df.columns]

    if "fecha" in df.columns:
        df["fecha"] = pd.to_datetime(df["fecha"], errors="coerce")

    if "provincia" in df.columns:
        df["provincia"] = df["provincia"].astype(str).str.strip()

    df = df.drop_duplicates()

    df.to_csv(CSV_STAGE, index=False)
    print("CSV transformado guardado en csv_stage.csv")
    print(df.head())


def transform_api():
    url = "https://disease.sh/v3/covid-19/historical/Ecuador?lastdays=all"
    response = requests.get(url, timeout=30)
    response.raise_for_status()

    data = response.json()
    timeline = data.get("timeline", {})

    cases = timeline.get("cases", {})
    deaths = timeline.get("deaths", {})
    recovered = timeline.get("recovered", {})

    df = pd.DataFrame({
        "fecha": list(cases.keys()),
        "casos_acumulados_api": list(cases.values()),
        "defunciones_acumuladas_api": [deaths.get(fecha) for fecha in cases.keys()],
        "recuperados_acumulados_api": [recovered.get(fecha) for fecha in cases.keys()]
    })

    df["fecha"] = pd.to_datetime(df["fecha"], format="%m/%d/%y", errors="coerce")
    df = df.sort_values("fecha").reset_index(drop=True)

    df["defunciones_diarias_api"] = df["defunciones_acumuladas_api"].diff()
    df["defunciones_diarias_api"] = df["defunciones_diarias_api"].fillna(
        df["defunciones_acumuladas_api"]
    )

    df.to_csv(API_STAGE, index=False)
    print("API transformada guardada en api_stage.csv")
    print(df.head())


def merge_data():
    df_csv = pd.read_csv(CSV_STAGE)
    df_api = pd.read_csv(API_STAGE)

    df_csv["fecha"] = pd.to_datetime(df_csv["fecha"], errors="coerce")
    df_api["fecha"] = pd.to_datetime(df_api["fecha"], errors="coerce")

    df_final = pd.merge(
        df_csv,
        df_api,
        on="fecha",
        how="left"
    )

    df_final.to_csv(FINAL_MERGED, index=False)
    print("Merge completado")
    print(df_final.head())
    print("Columnas finales:", df_final.columns.tolist())


def quality_check():
    df = pd.read_csv(FINAL_MERGED)

    if df.empty:
        raise ValueError("El dataset final está vacío")

    if "fecha" not in df.columns:
        raise ValueError("Falta la columna fecha")

    nulls_fecha = df["fecha"].isnull().sum()
    if nulls_fecha > 0:
        raise ValueError(f"Hay {nulls_fecha} valores nulos en fecha")

    if "defunciones_acumuladas_api" not in df.columns:
        raise ValueError("No se integró la columna defunciones_acumuladas_api")

    print("Quality check aprobado")
    print(f"Filas: {len(df)}")
    print(f"Columnas: {len(df.columns)}")


def load_to_postgres():
    df = pd.read_csv(FINAL_MERGED)

    user = "postgres"
    password = "postgres"
    host = "localhost"
    port = "5432"
    db_name = "covid_pipeline"

    engine = create_engine(
        f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
    )

    df.to_sql("covid_ecuador_api_merge", engine, if_exists="replace", index=False)
    print("Datos cargados en PostgreSQL correctamente")


# =========================
# DAG
# =========================
default_args = {
    "owner": "sebas",
    "start_date": datetime(2026, 4, 14),
    "retries": 1
}

with DAG(
    dag_id="covid_parallel_pipeline",
    default_args=default_args,
    schedule=None,
    catchup=False,
    description="Pipeline paralelo CSV + API para Ecuador"
) as dag:

    task_read_csv = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv
    )

    task_extract_api = PythonOperator(
        task_id="extract_api",
        python_callable=extract_api
    )

    task_transform_csv = PythonOperator(
        task_id="transform_csv",
        python_callable=transform_csv
    )

    task_transform_api = PythonOperator(
        task_id="transform_api",
        python_callable=transform_api
    )

    task_merge = PythonOperator(
        task_id="merge_data",
        python_callable=merge_data
    )

    task_quality = PythonOperator(
        task_id="quality_check",
        python_callable=quality_check
    )

    task_load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres
    )

    # Paralelo
    task_read_csv >> task_transform_csv
    task_extract_api >> task_transform_api

    # Unión
    [task_transform_csv, task_transform_api] >> task_merge >> task_quality >> task_load

from datetime import datetime
import os
import json
import time
import requests
import pandas as pd
from sqlalchemy import create_engine
from kafka import KafkaProducer

from airflow import DAG
from airflow.operators.python import PythonOperator

# ==========================================
# CONFIGURACIONES Y RUTAS
# ==========================================
BASE_DIR = os.path.expanduser("~/covid_pipeline/data")
os.makedirs(BASE_DIR, exist_ok=True)

# Rutas de archivos temporales
API_RAW = os.path.join(BASE_DIR, "api_raw.json")
CSV_RAW = os.path.join(BASE_DIR, "csv_raw.csv")
MERGED_DATA = os.path.join(BASE_DIR, "merged_data.csv")

# Conexiones
# Nota: Si Airflow corre fuera de Docker, usa localhost. Si corre dentro, usa postgres_dw.
DB_URI = "postgresql+psycopg2://admin:adminpassword@covid_postgres_dw:5432/covid_dw"
KAFKA_BROKER = 'kafka:29092'
KAFKA_TOPIC = 'covid_metrics_stream'

# ==========================================
# 1. TAREAS DE EXTRACCIÓN (Extract)
# ==========================================
def extract_api():
    """Extrae datos de la API pública disease.sh"""
    url = "https://disease.sh/v3/covid-19/historical/Ecuador?lastdays=30"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(API_RAW, "w", encoding="utf-8") as f:
        json.dump(response.json(), f)
    print("Datos de la API extraídos correctamente.")

def extract_db_mock():
    """Simula la extracción de una base de datos a un CSV local"""
    with open(API_RAW, "r") as _f:
        _api_data = json.load(_f)
    fechas = list(_api_data["timeline"]["cases"].keys())
    df = pd.DataFrame({
        "fecha": fechas,
        "provincia": ["Nacional"] * len(fechas),
        "vacunas_diarias": [15000 + i*100 for i in range(len(fechas))]
    })
    df.to_csv(CSV_RAW, index=False)
    print("Datos de la base de datos (CSV) extraídos correctamente.")

# ==========================================
# 2. TAREAS DE TRANSFORMACIÓN Y MERGE (Transform)
# ==========================================
def transform_and_merge():
    """Limpia y une los datos de ambas fuentes"""
    # 1. Cargar API
    with open(API_RAW, "r") as f:
        data_api = json.load(f)
    
    cases = data_api["timeline"]["cases"]
    deaths = data_api["timeline"]["deaths"]
    
    df_api = pd.DataFrame({
        "fecha": list(cases.keys()),
        "casos_acumulados": list(cases.values()),
        "muertes_acumuladas": list(deaths.values())
    })
    
    # 2. Cargar CSV (DB)
    df_csv = pd.read_csv(CSV_RAW)
    
    # 3. Merge y Limpieza
    df_merged = pd.merge(df_api, df_csv, on="fecha", how="inner")
    df_merged["fecha_dt"] = pd.to_datetime(df_merged["fecha"], format="%m/%d/%y")
    df_merged = df_merged.sort_values("fecha_dt")
    
    # Calcular métricas diarias (diferencia del acumulado)
    df_merged["casos_nuevos"] = df_merged["casos_acumulados"].diff().fillna(0)
    df_merged["muertes_diarias"] = df_merged["muertes_acumuladas"].diff().fillna(0)
    df_merged = df_merged[df_merged["casos_nuevos"] > 0].reset_index(drop=True)
    
    df_merged.to_csv(MERGED_DATA, index=False)
    print("Datos transformados y unidos correctamente.")

# ==========================================
# 3. TAREA DE CARGA: MODELO DIMENSIONAL (Load)
# ==========================================
def load_star_schema():
    """Carga los datos en PostgreSQL utilizando un modelo de estrella"""
    df = pd.read_csv(MERGED_DATA)
    df["fecha_dt"] = pd.to_datetime(df["fecha_dt"])
    
    engine = create_engine(DB_URI)
    
    # --- DIMENSIÓN TIEMPO (dim_tiempo) ---
    dim_tiempo = pd.DataFrame({"fecha_completa": df["fecha_dt"].unique()})
    dim_tiempo["id_tiempo"] = dim_tiempo["fecha_completa"].dt.strftime("%Y%m%d").astype(int)
    dim_tiempo["año"] = dim_tiempo["fecha_completa"].dt.year
    dim_tiempo["mes"] = dim_tiempo["fecha_completa"].dt.month
    dim_tiempo["dia"] = dim_tiempo["fecha_completa"].dt.day
    
    dim_tiempo.to_sql("dim_tiempo", engine, if_exists="replace", index=False)
    
    # --- DIMENSIÓN UBICACIÓN (dim_ubicacion) ---
    dim_ubicacion = pd.DataFrame({
        "id_ubicacion": [1],
        "pais": ["Ecuador"],
        "provincia": ["Nacional"]
    })
    dim_ubicacion.to_sql("dim_ubicacion", engine, if_exists="replace", index=False)
    
    # --- TABLA DE HECHOS (fact_covid_metricas) ---
    fact_covid = df.copy()
    fact_covid["id_tiempo"] = fact_covid["fecha_dt"].dt.strftime("%Y%m%d").astype(int)
    fact_covid["id_ubicacion"] = 1 # Llave foránea a dim_ubicacion
    
    # Seleccionar solo las llaves y las métricas para la tabla de hechos
    fact_covid = fact_covid[[
        "id_tiempo", "id_ubicacion", 
        "casos_nuevos", "muertes_diarias", "vacunas_diarias"
    ]]
    
    fact_covid.to_sql("fact_covid_metricas", engine, if_exists="replace", index=False)
    print("Modelo Dimensional (Star Schema) cargado exitosamente en la base de datos.")

# ==========================================
# 4. TAREA DE STREAMING (Kafka Producer)
# ==========================================
def stream_to_kafka():
    """Simula el streaming en tiempo real iterando sobre la tabla de hechos"""
    # Conectar al DW y leer la tabla de hechos unida a la dimensión de tiempo
    engine = create_engine(DB_URI)
    query = """
        SELECT t.fecha_completa as fecha, f.casos_nuevos, f.muertes_diarias, f.vacunas_diarias
        FROM fact_covid_metricas f
        JOIN dim_tiempo t ON f.id_tiempo = t.id_tiempo
        ORDER BY t.fecha_completa ASC
    """
    df_facts = pd.read_sql(query, engine)
    
    # Configurar Productor
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    
    print(f"Iniciando streaming hacia el tópico {KAFKA_TOPIC}...")
    
    # Iterar y simular el retraso (Requisito del PDF)
    for index, row in df_facts.iterrows():
        payload = {
            "fecha": str(row["fecha"]),
            "casos_nuevos": float(row["casos_nuevos"]),
            "muertes_diarias": float(row["muertes_diarias"]),
            "vacunas_diarias": float(row["vacunas_diarias"])
        }
        producer.send(KAFKA_TOPIC, value=payload)
        print(f"Enviado: {payload}")
        time.sleep(2) # Retraso de 2 segundos para simular tiempo real

    producer.flush()
    producer.close()
    
    print("Streaming finalizado.")


# ==========================================
# DEFINICIÓN DEL DAG
# ==========================================
default_args = {
    "owner": "sebas",
    "start_date": datetime(2026, 4, 14),
    "retries": 1
}

with DAG(
    dag_id="covid_modular_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Pipeline Modular: Extracción, Star Schema y Kafka Streaming"
) as dag:

    t_extract_api = PythonOperator(task_id="extract_api", python_callable=extract_api)
    t_extract_db = PythonOperator(task_id="extract_db_mock", python_callable=extract_db_mock)
    
    t_transform = PythonOperator(task_id="transform_and_merge", python_callable=transform_and_merge)
    t_load_dw = PythonOperator(task_id="load_star_schema", python_callable=load_star_schema)
    t_stream_kafka = PythonOperator(task_id="kafka_producer_stream", python_callable=stream_to_kafka)

    # Definir dependencias
    [t_extract_api, t_extract_db] >> t_transform >> t_load_dw >> t_stream_kafka
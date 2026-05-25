# 🦠 COVID-19 ETL Pipeline — Ecuador

Pipeline de datos end-to-end que extrae, transforma y carga métricas de COVID-19 de Ecuador, transmite los resultados en tiempo real mediante Apache Kafka y los visualiza en un dashboard interactivo con Streamlit.

---

## 📐 Arquitectura

```
API REST (covid19api)          CSV simulado (DB mock)
        │                               │
        └──────────┬────────────────────┘
                   ▼
         [Airflow — Orquestador]
          extract → transform → load → stream
                                  │          │
                            PostgreSQL     Kafka
                           (Star Schema)     │
                                             ▼
                                       Streamlit Dashboard
```

### Componentes

| Servicio | Tecnología | Puerto |
|---|---|---|
| Orquestador | Apache Airflow 2.7.1 | 8080 |
| Data Warehouse | PostgreSQL 13 | 5432 |
| Streaming broker | Apache Kafka 7.3.0 | 9092 |
| Coordinador Kafka | Zookeeper 7.3.0 | 2181 |
| Dashboard | Streamlit | 8501 |

### Modelo dimensional (Star Schema)

```
dim_tiempo ──┐
             ├── fact_covid_metricas
dim_ubicacion┘
```

- `dim_tiempo`: id_tiempo, fecha_completa, año, mes, dia
- `dim_ubicacion`: id_ubicacion, pais, provincia
- `fact_covid_metricas`: id_tiempo, id_ubicacion, casos_nuevos, muertes_diarias, vacunas_diarias

---

## 📁 Estructura del proyecto

```
ETL_Project_Airflow/
├── dags/
│   └── Airflow_ETL_dag.py       # DAG principal del pipeline
├── stream/
│   └── dashboard_streaming.py   # Dashboard Streamlit
├── dataset/
│   └── dataset.csv              # Dataset base
├── covid_pipeline_data/         # Archivos intermedios (generados en runtime)
│   ├── api_raw.json
│   ├── csv_raw.csv
│   └── merged_data.csv
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── setup.sh                     # Setup para Linux/Mac/WSL2
├── setup.bat                    # Setup para Windows
└── README.md
```

---

## ✅ Requisitos previos

### Windows con WSL2 (recomendado)
- Windows 10/11 con WSL2 habilitado
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y corriendo
- Git

### Linux / Mac
- Docker Engine 20.10+
- Docker Compose plugin
- `sudo` disponible
- Git

> **Nota sobre espacio en disco:** El proyecto requiere al menos 8 GB libres para las imágenes Docker. En Linux, si el disco del sistema operativo tiene poco espacio, el script de setup mueve automáticamente Docker a `/home`.

---

## 🚀 Reproducir resultados paso a paso

### Paso 1 — Instalar Docker Desktop (solo Windows)

1. Descarga [Docker Desktop para Windows](https://www.docker.com/products/docker-desktop/)
2. Ejecuta el instalador y marca ✅ **Use WSL 2 instead of Hyper-V**
3. Reinicia Windows
4. Abre Docker Desktop → **Settings → Resources → WSL Integration**
   - Activa **"Enable integration with my default WSL distro"**
   - Activa tu distro (Ubuntu, Debian, etc.) → **Apply & Restart**
5. Verifica en tu terminal WSL:

```bash
docker --version
docker compose version
```

---

### Paso 2 — Clonar el repositorio

```bash
git clone https://github.com/BayHarborBtchr/ETL_Project_Airflow.git
cd ETL_Project_Airflow
```

---

### Paso 3 — Levantar los contenedores

**Linux / Mac / WSL2:**

```bash
chmod +x setup.sh
bash setup.sh
```

**Windows (CMD):**

```bat
setup.bat
```

El script realiza automáticamente:

1. Verifica e instala Docker si no está presente
2. Crea los directorios necesarios con los permisos correctos
3. Mueve Docker a `/home` si el disco del OS tiene poco espacio (solo Linux)
4. Levanta todos los servicios con `docker compose up`
5. Espera a que Kafka esté listo y resetea el offset del consumer

Monitorea que todos los servicios estén corriendo (~2-3 minutos):

```bash
docker compose ps
```

Todos deben aparecer en estado `running` o `healthy`.

---

### Paso 4 — Ejecutar el pipeline

Dispara el DAG desde la terminal:

```bash
docker exec -it airflow_webserver airflow dags trigger covid_modular_pipeline
```

O desde la UI de Airflow en `http://localhost:8080`:
- Usuario: `admin` | Contraseña: `admin`
- Busca `covid_modular_pipeline` → botón **Trigger DAG**

---

### Paso 5 — Ver el dashboard

Mientras el DAG está corriendo, abre en tu navegador:

```
http://localhost:8501
```

El dashboard se actualiza automáticamente con cada mensaje que llega desde Kafka.

---

## 🔄 Etapas del pipeline

```
extract_api ──┐
              ├── transform_and_merge ── load_star_schema ── kafka_producer_stream
extract_db_mock┘
```

| Tarea | Descripción |
|---|---|
| `extract_api` | Consume datos de casos y muertes desde la API pública de COVID-19 |
| `extract_db_mock` | Simula extracción de una base de datos generando datos de vacunación |
| `transform_and_merge` | Limpia, une y calcula métricas diarias (diff sobre acumulados) |
| `load_star_schema` | Carga el modelo dimensional en PostgreSQL |
| `kafka_producer_stream` | Publica cada registro como mensaje JSON en Kafka |

---

## 🛠️ Solución de problemas comunes

**Airflow no inicia / credenciales no funcionan**
```bash
docker exec -it airflow_webserver airflow users delete --username admin
docker exec -it airflow_webserver airflow users create \
  --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com --password admin
```

**Kafka no conecta desde los contenedores**

Verifica que el broker esté corriendo y en la red correcta:
```bash
docker compose ps kafka
docker exec -it covid_dashboard python -c \
  "from kafka import KafkaConsumer; c = KafkaConsumer(bootstrap_servers=['kafka:29092']); print('OK')"
```

**Dashboard no muestra datos**

Resetea el offset del consumer y reinicia el dashboard:
```bash
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group streamlit-dashboard-group \
  --reset-offsets --to-earliest \
  --topic covid_metrics_stream --execute
docker compose restart dashboard
```

**Sin espacio en disco (Linux)**

El script de setup lo maneja automáticamente. Si necesitas hacerlo manualmente:
```bash
docker system prune -a --volumes
```

---

## 🔧 Variables de entorno

| Variable | Servicio | Valor por defecto | Descripción |
|---|---|---|---|
| `POSTGRES_USER` | postgres | `admin` | Usuario de la base de datos |
| `POSTGRES_PASSWORD` | postgres | `adminpassword` | Contraseña de la base de datos |
| `POSTGRES_DB` | postgres | `covid_dw` | Nombre de la base de datos |
| `KAFKA_BROKER` | dashboard | `kafka:29092` | Dirección del broker Kafka |
| `_PIP_ADDITIONAL_REQUIREMENTS` | airflow | `kafka-python psycopg2-binary` | Paquetes adicionales de Python |

---

## 📦 Dependencias Python (requirements.txt)

```
streamlit
kafka-python
pandas
sqlalchemy
psycopg2-binary
requests
```

---

## 🗒️ Notas

- El DAG usa `sequential_executor` (modo standalone de Airflow) — adecuado para desarrollo y demos, no para producción.
- Los datos de COVID-19 provienen de una API pública y pueden estar desactualizados o tener gaps temporales. El pipeline filtra automáticamente los días sin variación en los acumulados.
- El tópico de Kafka `covid_metrics_stream` se crea automáticamente al primer mensaje enviado.
- El volumen `pgdata` persiste los datos de PostgreSQL entre reinicios. Para un reset completo: `docker compose down -v`.

---

## 📄 Licencia

MIT

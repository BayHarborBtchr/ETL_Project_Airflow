import os
import streamlit as st
from kafka import KafkaConsumer
import json
import pandas as pd
import time

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'kafka:29092')
KAFKA_TOPIC = 'covid_metrics_stream'

st.set_page_config(
    page_title="COVID-19 Real-Time Monitor",
    page_icon="🦠",
    layout="wide"
)

st.title("📊 Monitor COVID-19 en Tiempo Real - Ecuador")
st.markdown("Este dashboard consume datos en vivo desde Apache Kafka transmitidos por el pipeline de Airflow.")

col1, col2, col3 = st.columns(3)
metric_casos = col1.empty()
metric_muertes = col2.empty()
metric_vacunas = col3.empty()

st.subheader("Tendencia de Casos Nuevos Diarios")
chart_placeholder = st.empty()
status = st.sidebar.empty()

if 'data_log' not in st.session_state:
    st.session_state['data_log'] = []

while True:
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='streamlit-dashboard-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=3000
        )
        status.success("✅ Conectado a Kafka.")

        for message in consumer:
            datos = message.value

            with metric_casos:
                st.metric(label="Casos Nuevos", value=f"{datos['casos_nuevos']:,.0f}")
            with metric_muertes:
                st.metric(label="Muertes Diarias", value=f"{datos['muertes_diarias']:,.0f}")
            with metric_vacunas:
                st.metric(label="Vacunas Aplicadas", value=f"{datos['vacunas_diarias']:,.0f}")

            st.session_state['data_log'].append({
                "Fecha": pd.to_datetime(datos['fecha']),
                "Casos Nuevos": datos['casos_nuevos']
            })

            if len(st.session_state['data_log']) > 30:
                st.session_state['data_log'].pop(0)

            df_chart = pd.DataFrame(st.session_state['data_log'])
            df_chart = df_chart.set_index("Fecha")

            with chart_placeholder:
                st.line_chart(df_chart, color="#ff4b4b")

        consumer.close()

        if st.session_state['data_log']:
            status.info("Esperando nuevos mensajes...")
        else:
            status.warning("Sin datos aún. Ejecuta el DAG en Airflow.")

    except Exception as e:
        status.error(f"Error: {e}")

    time.sleep(5)

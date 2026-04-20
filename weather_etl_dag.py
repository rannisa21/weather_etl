from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from google.cloud import bigquery
import logging

# ============================================================
# KONFIGURASI — Ubah sesuai project Google Cloud kamu
# ============================================================
GCP_PROJECT_ID = "weather-etl-project-493709"   # ← Ganti dengan Project ID kamu
BQ_DATASET = "weather_data"
BQ_TABLE = "jakarta_daily_weather"
# ============================================================

# Argumen default untuk DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def extract_weather_data(**context):
    """
    EXTRACT: Ambil data cuaca Jakarta dari Open-Meteo API.
    API ini gratis, tidak perlu API key sama sekali!
    """
    logging.info("Mulai mengambil data cuaca dari API...")

    # Koordinat Jakarta: latitude -6.2, longitude 106.8
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": -6.2,
        "longitude": 106.8,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "windspeed_10m_max",
            "weathercode"
        ],
        "timezone": "Asia/Jakarta",
        "past_days": 7    # Ambil 7 hari ke belakang
    }

    response = requests.get(url, params=params)
    response.raise_for_status()  # Error kalau API gagal

    data = response.json()
    logging.info(f"Berhasil mengambil data: {len(data['daily']['time'])} hari")

    # Simpan data ke XCom (cara Airflow berbagi data antar task)
    return data


def transform_weather_data(**context):
    """
    TRANSFORM: Ubah data JSON mentah menjadi format tabel yang rapi.
    """
    logging.info("Mulai transformasi data...")

    # Ambil data dari task sebelumnya (extract)
    ti = context['task_instance']
    raw_data = ti.xcom_pull(task_ids='extract_weather')

    daily = raw_data['daily']

    # Buat tabel dari data harian
    rows = []
    for i in range(len(daily['time'])):
        # Kode cuaca ke deskripsi
        wmo_code = daily['weathercode'][i]
        weather_desc = interpret_weather_code(wmo_code)

        row = {
            'date': daily['time'][i],
            'city': 'Jakarta',
            'temp_max_celsius': daily['temperature_2m_max'][i],
            'temp_min_celsius': daily['temperature_2m_min'][i],
            'precipitation_mm': daily['precipitation_sum'][i] or 0.0,
            'windspeed_max_kmh': daily['windspeed_10m_max'][i],
            'weather_code': wmo_code,
            'weather_description': weather_desc,
            'loaded_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        }
        rows.append(row)

    logging.info(f"Berhasil transform {len(rows)} baris data")
    return rows


def interpret_weather_code(code):
    """Helper: ubah kode WMO ke deskripsi cuaca yang mudah dibaca."""
    if code == 0:
        return "Cerah"
    elif code in [1, 2, 3]:
        return "Berawan sebagian"
    elif code in [45, 48]:
        return "Berkabut"
    elif code in [51, 53, 55]:
        return "Gerimis ringan"
    elif code in [61, 63, 65]:
        return "Hujan"
    elif code in [80, 81, 82]:
        return "Hujan lebat"
    elif code in [95, 96, 99]:
        return "Badai petir"
    else:
        return f"Kode {code}"


def load_to_bigquery(**context):
    """
    LOAD: Upload data yang sudah bersih ke Google BigQuery.
    """
    logging.info("Mulai upload ke BigQuery...")

    ti = context['task_instance']
    rows = ti.xcom_pull(task_ids='transform_weather')

    # Konversi ke DataFrame pandas
    df = pd.DataFrame(rows)
    df['date'] = pd.to_datetime(df['date'])
    df['loaded_at'] = pd.to_datetime(df['loaded_at'])

    # Inisialisasi BigQuery client
    client = bigquery.Client(project=GCP_PROJECT_ID)
    table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"

    # Konfigurasi: kalau tabel belum ada, buat otomatis
    # WRITE_TRUNCATE = hapus data lama, ganti dengan data baru
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",
        autodetect=True,
    )

    # Upload!
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # Tunggu sampai selesai

    table = client.get_table(table_id)
    logging.info(f"Berhasil! Tabel sekarang punya {table.num_rows} baris.")
    return f"Loaded {len(rows)} rows to {table_id}"


# ============================================================
# DEFINISI DAG — Ini adalah "jadwal" pipeline kita
# ============================================================
with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline: ambil data cuaca Jakarta dan load ke BigQuery',
    schedule_interval='@daily',   # Jalankan setiap hari otomatis
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['weather', 'etl', 'bigquery'],
) as dag:

    # Task 1: Extract
    extract_task = PythonOperator(
        task_id='extract_weather',
        python_callable=extract_weather_data,
    )

    # Task 2: Transform
    transform_task = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather_data,
    )

    # Task 3: Load
    load_task = PythonOperator(
        task_id='load_to_bigquery',
        python_callable=load_to_bigquery,
    )

    # Urutan eksekusi: extract → transform → load
    extract_task >> transform_task >> load_task
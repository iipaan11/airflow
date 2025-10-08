# # dags/weather_bangkok_etl_fixed.py
# from airflow import DAG
# from airflow.operators.python import PythonOperator, get_current_context
# from datetime import datetime, timedelta
# import os

# # ====== CONFIG ======
# DATA_DIR = "/opt/airflow/data"
# CITY = "Bangkok"
# LAT, LON = 13.7563, 100.5018
# TIMEZONE = "Asia/Bangkok"
# OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# # DB (override via ENV if needed)
# DB_HOST = os.getenv("PG_HOST", "recalls_db")
# DB_NAME = os.getenv("PG_NAME", "recalls_db")
# DB_USER = os.getenv("PG_USER", "admin")
# DB_PSWD = os.getenv("PG_PSWD", "admin")
# DB_PORT = int(os.getenv("PG_PORT", "5432"))
# TABLE_SCHEMA = "data"
# TABLE_NAME = "weather_daily"

# # ====== EXTRACT ======
# def extract_data():
#     import json
#     import requests
#     from datetime import datetime, timedelta
#     try:
#         from pytz import timezone
#     except Exception as e:
#         raise RuntimeError("Missing dependency: pytz. Install with 'pip install pytz'") from e

#     tz = timezone(TIMEZONE)
#     today = datetime.now(tz).date()
#     yesterday = today - timedelta(days=1)

#     params = {
#         "latitude": LAT,
#         "longitude": LON,
#         "timezone": TIMEZONE,
#         "daily": ",".join([
#             "temperature_2m_max",
#             "temperature_2m_min",
#             "apparent_temperature_max",
#             "apparent_temperature_min",
#             "precipitation_sum",
#             "rain_sum",
#             "windspeed_10m_max",
#             "winddirection_10m_dominant",
#             "sunrise",
#             "sunset",
#         ]),
#         "start_date": yesterday.isoformat(),
#         "end_date": today.isoformat(),
#     }

#     os.makedirs(DATA_DIR, exist_ok=True)
#     resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
#     resp.raise_for_status()
#     data = resp.json()

#     raw_path = f"{DATA_DIR}/weather_raw_{CITY.lower()}.json"
#     with open(raw_path, "w", encoding="utf-8") as f:
#         json.dump(data, f, ensure_ascii=False, indent=2)

#     ctx = get_current_context()
#     ctx['ti'].xcom_push(key='raw_json_path', value=raw_path)
#     print(f"[extract] Wrote raw to {raw_path}")

# # ====== TRANSFORM ======
# def transform_data():
#     import json
#     try:
#         import pandas as pd
#     except Exception as e:
#         raise RuntimeError("Missing dependency: pandas. Install with 'pip install pandas'") from e

#     ctx = get_current_context()
#     raw_path = ctx['ti'].xcom_pull(key='raw_json_path', task_ids='extract')

#     with open(raw_path, "r", encoding="utf-8") as f:
#         data = json.load(f)

#     daily = data.get("daily", {})
#     df = pd.DataFrame(daily)

#     if "time" in df.columns:
#         df = df.rename(columns={"time": "date"})

#     for col in ["date", "sunrise", "sunset"]:
#         if col in df.columns:
#             df[col] = pd.to_datetime(df[col])

#     df["city"] = CITY
#     df["latitude"] = data.get("latitude", LAT)
#     df["longitude"] = data.get("longitude", LON)

#     out_csv = f"{DATA_DIR}/weather_{CITY.lower()}_daily.csv"
#     df.to_csv(out_csv, index=False, encoding="utf-8")

#     ctx['ti'].xcom_push(key='csv_path', value=out_csv)
#     print(f"[transform] Saved CSV to {out_csv} ({len(df)} rows)")

# # ====== LOAD ======
# def load_to_db(db_host, db_name, db_user, db_pswd, db_port, schema, table):
#     try:
#         import pandas as pd
#         from sqlalchemy import create_engine, text
#     except Exception as e:
#         raise RuntimeError("Missing dependency: sqlalchemy or pandas. Install with 'pip install sqlalchemy pandas psycopg2-binary'") from e

#     ctx = get_current_context()
#     csv_path = ctx['ti'].xcom_pull(key='csv_path', task_ids='transform')
#     df = pd.read_csv(csv_path)
#     df['data_ingested_at'] = datetime.utcnow()

#     engine = create_engine(f"postgresql+psycopg2://{db_user}:{db_pswd}@{db_host}:{db_port}/{db_name}")
#     with engine.connect() as conn:
#         conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema};"))
#     df.to_sql(table, con=engine, schema=schema, if_exists='append', index=False)

#     print(f"[load] Loaded {len(df)} rows into {db_name}.{schema}.{table}")

# # ====== DAG ======
# default_args = {
#     'owner': 'airflow',
#     'depends_on_past': False,
#     'start_date': datetime(2025, 9, 1),
#     'email_on_failure': False,
#     'email_on_retry': False,
#     'retries': 1,
#     'retry_delay': timedelta(minutes=5),
# }

# dag = DAG(
#     'weather_bangkok_etl_fixed',
#     default_args=default_args,
#     description='ETL (Open-Meteo free API) → CSV → Postgres (Airflow 2 friendly)',
#     schedule_interval=timedelta(days=1),
#     catchup=False,
# )

# extract = PythonOperator(
#     task_id='extract',
#     python_callable=extract_data,
#     dag=dag,
# )

# transform = PythonOperator(
#     task_id='transform',
#     python_callable=transform_data,
#     dag=dag,
# )

# load = PythonOperator(
#     task_id='load',
#     python_callable=load_to_db,
#     op_kwargs={
#         'db_host': DB_HOST,
#         'db_name': DB_NAME,
#         'db_user': DB_USER,
#         'db_pswd': DB_PSWD,
#         'db_port': DB_PORT,
#         'schema': TABLE_SCHEMA,
#         'table': TABLE_NAME,
#     },
#     dag=dag,
# )

# extract >> transform >> load

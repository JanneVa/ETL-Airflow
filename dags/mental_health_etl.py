"""Airflow DAG que construye una tubería ETL para datos de salud mental de la OMS (GHO API).

Pasos:
    1. Extract: descarga indicadores de salud mental del API GHO de la OMS.
    2. Transform: limpia, enriquece y crea features/kpis por país/región.
    3. Load: persiste datasets en PostgreSQL para dashboards.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
from datetime import timedelta
from pathlib import Path
from typing import Generator

import pandas as pd
import pendulum
import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
TMP_DIR = DATA_DIR / "tmp"

for folder in (RAW_DIR, PROCESSED_DIR, TMP_DIR):
    folder.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://ghoapi.azureedge.net/api"
# Indicadores clave de salud mental en GHO
MENTAL_HEALTH_INDICATORS = [
    "MH_12",  # Suicide rate
    "MH_1",   # Prevalence of depression
    "MH_2",   # Prevalence of anxiety disorders
    "MH_3",   # Mental health service coverage
]

# Regiones prioritarias (puedes expandir)
TARGET_COUNTRIES = ["MEX", "USA", "CAN", "BRA", "ARG", "COL", "CHL", "PER"]  # América
TARGET_REGIONS = ["AMR", "EUR", "WPR", "AFR", "EMR", "SEAR"]  # Regiones OMS


def _parse_env_datetime(var_name: str, default: pendulum.DateTime) -> pendulum.DateTime:
    raw_value = os.getenv(var_name)
    if not raw_value:
        return default
    try:
        parsed = pendulum.parse(raw_value)
        if parsed.timezone is None:
            parsed = parsed.replace(tz="UTC")
        return parsed
    except Exception as exc:
        logging.warning("No se pudo parsear %s='%s': %s. Usando valor por defecto.", var_name, raw_value, exc)
        return default


START_YEAR = int(os.getenv("MENTAL_HEALTH_START_YEAR", "2015"))
END_YEAR = int(os.getenv("MENTAL_HEALTH_END_YEAR", str(pendulum.now().year)))


def extract_mental_health_data(**context):
    """Extrae datos de salud mental del API GHO."""
    raw_files: list[str] = []
    
    for indicator_code in MENTAL_HEALTH_INDICATORS:
        try:
            # Query OData para obtener datos del indicador
            url = f"{BASE_URL}/{indicator_code}"
            params = {
                "$format": "json",
            }
            
            response = requests.get(url, params=params, timeout=60)
            response.raise_for_status()
            
            data = response.json()
            records = data.get("value", [])
            
            if not records:
                logging.info("Indicador %s sin datos", indicator_code)
                continue
            
            # Filtrar por países/regiones objetivo y rango de años
            filtered_records = [
                r for r in records
                if (
                    (r.get("SpatialDim") in TARGET_COUNTRIES or r.get("SpatialDimType") == "REGION")
                    and r.get("SpatialDim") in TARGET_REGIONS + TARGET_COUNTRIES
                )
                and (
                    r.get("TimeDim") is not None
                    and START_YEAR <= int(str(r.get("TimeDim", "0"))[:4]) <= END_YEAR
                )
            ]
            
            if not filtered_records:
                logging.warning("Indicador %s sin datos después del filtro", indicator_code)
                continue
            
            raw_path = RAW_DIR / f"mental_health_{indicator_code}_{pendulum.now().int_timestamp}.json"
            with raw_path.open("w", encoding="utf-8") as f:
                json.dump({"indicator": indicator_code, "data": filtered_records}, f, indent=2)
            
            raw_files.append(str(raw_path))
            logging.info("Descargados %s registros para indicador %s", len(filtered_records), indicator_code)
            
        except requests.RequestException as exc:
            logging.exception("Fallo al descargar indicador %s", indicator_code)
            # Continuar con otros indicadores en lugar de fallar todo
            continue
        except Exception as exc:
            logging.exception("Error inesperado procesando indicador %s", indicator_code)
            continue
    
    if not raw_files:
        raise AirflowException("No se pudieron descargar datos de salud mental del API GHO")
    
    return raw_files


def transform_mental_health_data(**context):
    """Transforma y enriquece los datos de salud mental."""
    ti = context["ti"]
    raw_files: list[str] = ti.xcom_pull(task_ids="extract_mental_health_data") or []
    
    if not raw_files:
        raise AirflowException("No hay datos crudos para transformar")
    
    all_records: list[dict] = []
    
    for raw_path in raw_files:
        with Path(raw_path).open("r", encoding="utf-8") as f:
            payload = json.load(f)
        
        indicator_code = payload.get("indicator")
        records = payload.get("data", [])
        
        for record in records:
            # Normalizar estructura de datos GHO
            all_records.append({
                "indicator_code": indicator_code,
                "country_code": record.get("SpatialDim"),
                "country_name": record.get("SpatialDimType") or "Unknown",
                "year": int(str(record.get("TimeDim", "0"))[:4]) if record.get("TimeDim") else None,
                "value": record.get("NumericValue"),
                "value_low": record.get("Value", {}).get("Low") if isinstance(record.get("Value"), dict) else None,
                "value_high": record.get("Value", {}).get("High") if isinstance(record.get("Value"), dict) else None,
                "dim1": record.get("Dim1"),  # Sex, Age, etc.
                "dim2": record.get("Dim2"),
            })
    
    df = pd.DataFrame(all_records)
    
    # Limpieza
    df = df.dropna(subset=["country_code", "year", "value"])
    df = df[df["year"] >= START_YEAR]
    df = df[df["year"] <= END_YEAR]
    
    if df.empty:
        raise AirflowException("No se encontraron registros válidos tras la limpieza")
    
    # Mapeo de códigos de indicadores a nombres legibles
    indicator_names = {
        "MH_12": "suicide_rate",
        "MH_1": "depression_prevalence",
        "MH_2": "anxiety_prevalence",
        "MH_3": "mental_health_coverage",
    }
    df["indicator_name"] = df["indicator_code"].map(indicator_names).fillna(df["indicator_code"])
    
    # Agregaciones por país y año
    country_year_metrics = (
        df.groupby(["country_code", "year", "indicator_name"])
        .agg(
            value_mean=("value", "mean"),
            value_min=("value", "min"),
            value_max=("value", "max"),
            record_count=("value", "count"),
        )
        .reset_index()
    )
    
    # Pivot para tener indicadores como columnas
    country_pivot = country_year_metrics.pivot_table(
        index=["country_code", "year"],
        columns="indicator_name",
        values="value_mean",
        aggfunc="mean",
    ).reset_index()
    
    # Agregaciones por país (consolidado)
    country_metrics = (
        df.groupby(["country_code", "indicator_name"])
        .agg(
            value_mean=("value", "mean"),
            value_latest=("value", lambda x: x.iloc[-1] if len(x) > 0 else None),
            years_available=("year", "nunique"),
        )
        .reset_index()
    )
    
    # Agregaciones por año (global/regional)
    yearly_metrics = (
        df.groupby(["year", "indicator_name"])
        .agg(
            value_mean=("value", "mean"),
            value_median=("value", "median"),
            countries_count=("country_code", "nunique"),
        )
        .reset_index()
    )
    
    timestamp = pendulum.now("UTC").int_timestamp
    clean_tmp = TMP_DIR / f"mental_health_clean_{timestamp}.parquet"
    country_year_tmp = TMP_DIR / f"mental_health_country_year_{timestamp}.parquet"
    country_tmp = TMP_DIR / f"mental_health_country_{timestamp}.parquet"
    yearly_tmp = TMP_DIR / f"mental_health_yearly_{timestamp}.parquet"
    
    df.to_parquet(clean_tmp, index=False)
    country_pivot.to_parquet(country_year_tmp, index=False)
    country_metrics.to_parquet(country_tmp, index=False)
    yearly_metrics.to_parquet(yearly_tmp, index=False)
    
    return {
        "clean_path": str(clean_tmp),
        "country_year_path": str(country_year_tmp),
        "country_path": str(country_tmp),
        "yearly_path": str(yearly_tmp),
        "kpi_total_records": len(df),
        "kpi_countries": df["country_code"].nunique(),
    }


def load_mental_health_outputs(**context):
    """Carga los datasets transformados a PostgreSQL en una base de datos separada."""
    ti = context["ti"]
    payload = ti.xcom_pull(task_ids="transform_mental_health_data") or {}
    
    if not payload:
        raise AirflowException("Transformación sin resultado")
    
    # Nombre de la base de datos para los datos del ETL (separada de Airflow)
    # Esta base de datos se crea automáticamente al iniciar PostgreSQL
    # mediante el script en postgres-init/01-create-etl-database.sql
    ETL_DB_NAME = "mental_health_data"
    
    # Conectar a la base de datos ETL (no a la de Airflow)
    # Obtener la URL de conexión de Airflow y cambiar el nombre de la base de datos
    conn_uri = os.getenv(
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
        "postgresql+psycopg2://airflow:airflow@postgres/airflow"
    )
    # Reemplazar solo el nombre de la base de datos al final (no el usuario)
    # Formato: postgresql+psycopg2://usuario:password@host/base_de_datos
    if conn_uri.endswith("/airflow"):
        etl_conn_uri = conn_uri[:-8] + f"/{ETL_DB_NAME}"  # Reemplazar solo "/airflow" al final
    elif "/airflow" in conn_uri:
        # Si está en medio, usar rsplit para reemplazar solo la última ocurrencia
        parts = conn_uri.rsplit("/", 1)
        if parts[1] == "airflow":
            etl_conn_uri = parts[0] + f"/{ETL_DB_NAME}"
        else:
            etl_conn_uri = f"{parts[0]}/{ETL_DB_NAME}"
    else:
        # Si no tiene /airflow, agregar el nombre de la BD al final
        etl_conn_uri = f"{conn_uri.rsplit('/', 1)[0]}/{ETL_DB_NAME}"
    
    # Crear engine para la base de datos ETL
    # Usar pool_pre_ping para verificar conexiones y echo=False para menos logs
    engine = create_engine(
        etl_conn_uri,
        pool_pre_ping=True,  # Verificar que la conexión esté activa antes de usarla
        echo=False,  # No mostrar SQL en logs
    )
    
    # Verificar que la base de datos existe
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            logging.info(" Conectado a la base de datos '%s'", ETL_DB_NAME)
    except Exception as e:
        raise AirflowException(
            f" No se pudo conectar a la base de datos '{ETL_DB_NAME}'. "
            f"Asegúrate de que el script de inicialización se haya ejecutado. Error: {str(e)}"
        )
    
    # Definir tablas y sus archivos correspondientes
    tables_config = [
        ("mental_health_clean", payload["clean_path"], "Datos completos de salud mental"),
        ("mental_health_country_year", payload["country_year_path"], "Datos por país y año"),
        ("mental_health_country", payload["country_path"], "Métricas agregadas por país"),
        ("mental_health_yearly", payload["yearly_path"], "Métricas agregadas por año"),
    ]
    
    loaded_tables = []
    
    for table_name, parquet_path, description in tables_config:
        try:
            # Cargar datos desde Parquet
            df = pd.read_parquet(parquet_path)
            
            if df.empty:
                logging.warning("DataFrame vacío para %s, saltando...", table_name)
                continue
            
            # Agregar timestamp de carga
            df["loaded_at"] = pendulum.now("UTC").to_datetime_string()
            
            # Guardar en PostgreSQL (base de datos separada mental_health_data)
            # Usar el engine de SQLAlchemy directamente para insertar datos
            # Esto evita problemas de compatibilidad con pandas.to_sql()
            
            # Eliminar datos existentes si es necesario (if_exists="replace")
            with engine.begin() as conn:
                # Eliminar todos los registros de la tabla
                conn.execute(text(f"TRUNCATE TABLE {table_name}"))
                
                # Convertir DataFrame a lista de diccionarios para inserción masiva
                records = df.to_dict('records')
                
                if records:
                    # Insertar en lotes de 1000 registros usando executemany
                    chunk_size = 1000
                    columns = list(records[0].keys())
                    placeholders = ', '.join([':' + col for col in columns])
                    insert_stmt = text(
                        f"INSERT INTO {table_name} ({', '.join(columns)}) "
                        f"VALUES ({placeholders})"
                    )
                    
                    for i in range(0, len(records), chunk_size):
                        chunk = records[i:i + chunk_size]
                        # Usar executemany para inserción eficiente
                        conn.execute(insert_stmt, chunk)
                    
                    logging.info(
                        " Tabla '%s' actualizada: %d registros insertados (%s)",
                        table_name,
                        len(df),
                        description,
                    )
                else:
                    logging.warning("No hay registros para insertar en %s", table_name)
            
            logging.info(
                " Tabla '%s' actualizada: %d registros insertados (%s)",
                table_name,
                len(df),
                description,
            )
            loaded_tables.append(table_name)
            
        except Exception as e:
            logging.error(" Error al cargar tabla '%s': %s", table_name, str(e))
            raise AirflowException(f"Error al cargar {table_name}: {str(e)}")
    
    # Crear índices para mejorar el rendimiento de consultas
    try:
        with engine.connect() as conn:
            # Índices para mental_health_clean
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_clean_country_year "
                "ON mental_health_clean(country_code, year);"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_clean_indicator "
                "ON mental_health_clean(indicator_name);"
            ))
            
            # Índices para mental_health_country_year
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_country_year_country "
                "ON mental_health_country_year(country_code, year);"
            ))
            
            # Índices para mental_health_country
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_country_code "
                "ON mental_health_country(country_code);"
            ))
            
            # Índices para mental_health_yearly
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_yearly_year "
                "ON mental_health_yearly(year, indicator_name);"
            ))
            
            conn.commit()
            logging.info(" Índices creados/actualizados en las tablas")
    except Exception as e:
        logging.warning("  No se pudieron crear índices: %s", str(e))
    
    ti.xcom_push(key="kpi_total_records", value=payload.get("kpi_total_records"))
    ti.xcom_push(key="kpi_countries", value=payload.get("kpi_countries"))
    ti.xcom_push(key="loaded_tables", value=loaded_tables)
    
    return {
        "loaded_tables": loaded_tables,
        "total_records": payload.get("kpi_total_records"),
        "countries": payload.get("kpi_countries"),
    }


def report_mental_health_kpis(**context):
    """Reporta KPIs de salud mental."""
    ti = context["ti"]
    total_records = ti.xcom_pull(task_ids="load_mental_health_outputs", key="kpi_total_records")
    countries = ti.xcom_pull(task_ids="load_mental_health_outputs", key="kpi_countries")
    
    if total_records is None:
        total_records = ti.xcom_pull(task_ids="transform_mental_health_data", key="kpi_total_records")
    if countries is None:
        countries = ti.xcom_pull(task_ids="transform_mental_health_data", key="kpi_countries")
    
    logging.info("Registros de salud mental procesados: %s (países: %s)", total_records, countries)


def _build_dag() -> DAG:
    default_args = {
        "owner": "data-team",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }
    
    with DAG(
        dag_id="mental_health_etl",
        description="ETL de datos de salud mental OMS (GHO API) para dashboard",
        default_args=default_args,
        schedule_interval="@monthly",  # Datos de salud mental se actualizan menos frecuentemente
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        tags=["mental-health", "who", "gho", "etl"],
    ) as dag:
        extract_task = PythonOperator(
            task_id="extract_mental_health_data",
            python_callable=extract_mental_health_data,
            provide_context=True,
        )
        
        transform_task = PythonOperator(
            task_id="transform_mental_health_data",
            python_callable=transform_mental_health_data,
            provide_context=True,
        )
        
        load_task = PythonOperator(
            task_id="load_mental_health_outputs",
            python_callable=load_mental_health_outputs,
            provide_context=True,
        )
        
        report_task = PythonOperator(
            task_id="report_mental_health_kpis",
            python_callable=report_mental_health_kpis,
            provide_context=True,
        )
        
        extract_task >> transform_task >> load_task >> report_task
    
    return dag


dag = _build_dag()


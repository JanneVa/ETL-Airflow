#!/bin/bash
# Script para crear la estructura de tablas en la base de datos ETL
# Este script se ejecuta automáticamente cuando PostgreSQL se inicia por primera vez
# Las tablas se crean si no existen (usando IF NOT EXISTS)

set -e

# Esperar a que la base de datos esté lista
until psql -U "$POSTGRES_USER" -d "mental_health_data" -c '\q' 2>/dev/null; do
  >&2 echo "Esperando a que la base de datos mental_health_data esté lista..."
  sleep 1
done

# Conectar a la base de datos mental_health_data y crear las tablas
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "mental_health_data" <<-EOSQL
    -- Tabla: mental_health_clean
    -- Contiene todos los registros limpios de salud mental
    CREATE TABLE IF NOT EXISTS mental_health_clean (
        indicator_code VARCHAR(50),
        country_code VARCHAR(10),
        country_name VARCHAR(255),
        year INTEGER,
        value NUMERIC,
        value_low NUMERIC,
        value_high NUMERIC,
        dim1 VARCHAR(100),
        dim2 VARCHAR(100),
        indicator_name VARCHAR(100),
        loaded_at TIMESTAMP
    );

    -- Tabla: mental_health_country_year
    -- Datos agregados por país y año con indicadores como columnas (pivot)
    CREATE TABLE IF NOT EXISTS mental_health_country_year (
        country_code VARCHAR(10),
        year INTEGER,
        suicide_rate NUMERIC,
        depression_prevalence NUMERIC,
        anxiety_prevalence NUMERIC,
        mental_health_coverage NUMERIC,
        loaded_at TIMESTAMP
    );

    -- Tabla: mental_health_country
    -- Métricas consolidadas por país
    CREATE TABLE IF NOT EXISTS mental_health_country (
        country_code VARCHAR(10),
        indicator_name VARCHAR(100),
        value_mean NUMERIC,
        value_latest NUMERIC,
        years_available INTEGER,
        loaded_at TIMESTAMP
    );

    -- Tabla: mental_health_yearly
    -- Métricas agregadas por año (global/regional)
    CREATE TABLE IF NOT EXISTS mental_health_yearly (
        year INTEGER,
        indicator_name VARCHAR(100),
        value_mean NUMERIC,
        value_median NUMERIC,
        countries_count INTEGER,
        loaded_at TIMESTAMP
    );

    -- Crear índices para mejorar el rendimiento de consultas

    -- Índices para mental_health_clean
    CREATE INDEX IF NOT EXISTS idx_clean_country_year 
        ON mental_health_clean(country_code, year);

    CREATE INDEX IF NOT EXISTS idx_clean_indicator 
        ON mental_health_clean(indicator_name);

    CREATE INDEX IF NOT EXISTS idx_clean_year 
        ON mental_health_clean(year);

    -- Índices para mental_health_country_year
    CREATE INDEX IF NOT EXISTS idx_country_year_code_year 
        ON mental_health_country_year(country_code, year);

    CREATE INDEX IF NOT EXISTS idx_country_year_year 
        ON mental_health_country_year(year);

    -- Índices para mental_health_country
    CREATE INDEX IF NOT EXISTS idx_country_code 
        ON mental_health_country(country_code);

    CREATE INDEX IF NOT EXISTS idx_country_indicator 
        ON mental_health_country(indicator_name);

    -- Índices para mental_health_yearly
    CREATE INDEX IF NOT EXISTS idx_yearly_year 
        ON mental_health_yearly(year, indicator_name);

    CREATE INDEX IF NOT EXISTS idx_yearly_indicator 
        ON mental_health_yearly(indicator_name);

    -- Conceder permisos al usuario airflow
    GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO airflow;
    GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO airflow;

    -- Configurar permisos por defecto para futuras tablas
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO airflow;
EOSQL

echo "✅ Estructura de tablas creada en la base de datos mental_health_data"


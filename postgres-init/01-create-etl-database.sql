-- Script de inicialización para crear la base de datos ETL
-- Este script se ejecuta automáticamente cuando PostgreSQL se inicia por primera vez
-- Solo se ejecuta si el volumen de datos está vacío (primera vez)

-- Crear base de datos para datos del ETL (separada de la base de datos de Airflow)
CREATE DATABASE mental_health_data;

-- Conceder permisos al usuario airflow
GRANT ALL PRIVILEGES ON DATABASE mental_health_data TO airflow;


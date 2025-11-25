#!/bin/bash
# Script para configurar permisos en la base de datos ETL
# Se ejecuta después de crear la base de datos

set -e

# Conectar a la base de datos mental_health_data y configurar permisos
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "mental_health_data" <<-EOSQL
    -- Crear esquema público si no existe (ya existe por defecto)
    CREATE SCHEMA IF NOT EXISTS public;
    
    -- Conceder permisos en el esquema
    GRANT ALL ON SCHEMA public TO airflow;
    
    -- Configurar permisos por defecto para futuras tablas y secuencias
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO airflow;
EOSQL

echo "✅ Permisos configurados en la base de datos mental_health_data"



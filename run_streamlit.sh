#!/bin/bash
# Script para ejecutar el dashboard Streamlit

echo "🚀 Iniciando Dashboard Streamlit de Salud Mental..."

# Verificar que streamlit esté instalado
if ! command -v streamlit &> /dev/null; then
    echo "⚠️  Streamlit no está instalado. Instalando..."
    pip install streamlit
fi

# Verificar que PostgreSQL esté corriendo
if ! docker-compose ps postgres | grep -q "Up"; then
    echo "⚠️  PostgreSQL no está corriendo. Iniciando contenedores..."
    docker-compose up -d postgres
    echo "⏳ Esperando a que PostgreSQL esté listo..."
    sleep 5
fi

# Verificar conexión a la base de datos
echo "🔍 Verificando conexión a la base de datos..."
if docker-compose exec -T postgres psql -U airflow -d mental_health_data -c "SELECT 1;" &> /dev/null; then
    echo "✅ Conexión a la base de datos exitosa"
else
    echo "❌ No se pudo conectar a la base de datos"
    echo "   Asegúrate de que PostgreSQL esté corriendo y que el puerto 5432 esté expuesto"
    exit 1
fi

# Verificar que hay datos en la base de datos
RECORD_COUNT=$(docker-compose exec -T postgres psql -U airflow -d mental_health_data -t -c "SELECT COUNT(*) FROM mental_health_clean;" 2>/dev/null | tr -d ' ')
if [ -z "$RECORD_COUNT" ] || [ "$RECORD_COUNT" = "0" ]; then
    echo "⚠️  No hay datos en la base de datos"
    echo "   Ejecuta el DAG de Airflow primero para cargar datos:"
    echo "   1. Ve a http://localhost:8080"
    echo "   2. Activa y ejecuta el DAG 'mental_health_etl'"
    echo ""
    read -p "¿Deseas continuar de todas formas? (s/n): " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Ss]$ ]]; then
        exit 1
    fi
else
    echo "✅ Base de datos contiene $RECORD_COUNT registros"
fi

# Ejecutar Streamlit
echo ""
echo "🌐 Iniciando Streamlit..."
echo "   El dashboard estará disponible en: http://localhost:8501"
echo ""
streamlit run dashboard/streamlit_app.py


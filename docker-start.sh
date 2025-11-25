#!/bin/bash

# Script para iniciar Airflow con Docker Compose

set -e

echo "Iniciando Airflow con Docker Compose..."
echo ""

# Verificar que Docker esté ejecutándose
if ! docker info > /dev/null 2>&1; then
    echo "Error: Docker no está ejecutándose. Por favor inicia Docker Desktop."
    exit 1
fi

# Verificar si es la primera vez
if [ ! -f ".airflow-initialized" ]; then
    echo "Primera ejecución: Inicializando Airflow..."
    docker-compose up airflow-init
    touch .airflow-initialized
    echo " Inicialización completada"
    echo ""
fi

# Iniciar servicios
echo "🔧 Iniciando servicios de Airflow..."
docker-compose up -d

echo ""
echo " Esperando a que los servicios estén listos..."
sleep 10

# Verificar estado
echo ""
echo " Estado de los servicios:"
docker-compose ps

echo ""
echo " Airflow está ejecutándose!"
echo ""
echo " Interfaz web: http://localhost:8080"
echo "   Usuario: airflow"
echo "   Contraseña: airflow"
echo ""
echo " Comandos útiles:"
echo "   Ver logs: docker-compose logs -f"
echo "   Detener: docker-compose down"
echo "   Ver DAGs: docker-compose exec airflow-webserver airflow dags list"
echo ""



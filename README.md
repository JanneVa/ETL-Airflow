# ETL Pipeline: Salud Mental - OMS (GHO API)

Pipeline ETL construido con Apache Airflow para procesar datos de salud mental de la Organización Mundial de la Salud (OMS) mediante su API Global Health Observatory (GHO).

## Justificación del Problema

La salud mental es un problema de salud pública crítico que afecta a millones de personas en todo el mundo. Según la OMS, los trastornos mentales representan una de las principales causas de discapacidad y carga de enfermedad a nivel global. Este proyecto analiza indicadores clave de salud mental (tasas de suicidio, prevalencia de depresión y ansiedad, cobertura de servicios) para identificar tendencias, comparar países y regiones, y priorizar la asignación de recursos.

**Relevancia**: La salud mental impacta directamente en la productividad económica, la calidad de vida, y el bienestar social. Los datos de la OMS permiten identificar brechas en la cobertura de servicios y correlacionar políticas públicas con resultados en salud mental.

**Problema**: La falta de visibilidad sobre las tendencias de salud mental y la eficacia de las políticas públicas dificulta la toma de decisiones informadas para asignar recursos, diseñar programas de prevención, y mejorar el acceso a servicios de salud mental.

**Beneficiarios**: 
- **Gobiernos y políticas públicas**: Para priorizar inversión en salud mental y evaluar el impacto de programas.
- **Organizaciones de salud**: Para identificar regiones con mayor necesidad de recursos.
- **Investigadores y académicos**: Para analizar tendencias y factores asociados.
- **Sociedad civil**: Para generar conciencia y abogar por mejores políticas de salud mental.

## Estructura del Proyecto

```
ETL Airflow/
├── dags/
│   └── mental_health_etl.py          # DAG principal de salud mental
├── dashboard/
│   ├── mental_health_dashboard.ipynb    # Dashboard con visualizaciones (Jupyter)
│   └── streamlit_app.py                 # Dashboard interactivo con Streamlit
├── scripts/
│   ├── generate_mental_health_sample.py  # Generador de datos de muestra
│   └── export_to_visualizers.py      # Exportar datos a otros formatos
├── postgres-init/                     # Scripts de inicialización de PostgreSQL
│   ├── 01-create-etl-database.sql    # Crea la base de datos ETL
│   ├── 02-setup-etl-database-permissions.sh  # Configura permisos
│   └── 03-create-etl-tables.sh       # Crea estructura de tablas
├── data/
│   ├── raw/                           # Datos crudos del API GHO
│   ├── processed/                     # Datos transformados (Parquet, backup)
│   ├── tmp/                           # Archivos temporales
│   └── export/                        # Datos exportados (CSV, Excel, JSON)
├── docker-compose.yml                 # Configuración de Docker Compose
├── Dockerfile                         # Imagen personalizada de Airflow
├── docker-start.sh                    # Script de ayuda para iniciar Docker
└── requirements.txt                   # Dependencias Python
```

## Componentes del DAG

### Extract
- Descarga indicadores de salud mental del API GHO de la OMS
- Indicadores incluidos:
  - `MH_12`: Tasa de suicidio (por 100,000 habitantes)
  - `MH_1`: Prevalencia de depresión (%)
  - `MH_2`: Prevalencia de ansiedad (%)
  - `MH_3`: Cobertura de servicios de salud mental (%)
- Filtra por países/regiones objetivo y rango de años (configurable)

### Transform
- Limpia y normaliza datos del API GHO
- Crea agregaciones por país, año, e indicador
- Genera métricas consolidadas (promedios, tendencias, rankings)
- Calcula índices de riesgo combinando múltiples indicadores

### Load
- Persiste los datasets transformados en **PostgreSQL** (base de datos separada)
- Los datos se guardan en la base de datos `mental_health_data` (separada de la BD de Airflow)
- Genera 4 tablas en el esquema `public`:
  - `mental_health_clean`: Datos completos limpios
  - `mental_health_country_year`: Datos pivotados por país y año
  - `mental_health_country`: Métricas agregadas por país
  - `mental_health_yearly`: Métricas agregadas por año
- También guarda archivos Parquet como backup en `data/processed/`
- Crea índices automáticamente para mejorar el rendimiento de consultas
- La base de datos se crea automáticamente al iniciar PostgreSQL mediante scripts en `postgres-init/`

### Scheduling
- Intervalo: `@monthly` 

### Error Handling
- Reintentos automáticos (2 intentos con delay de 5 minutos)
- Manejo de errores por indicador (continúa con otros si uno falla)
- Logging detallado de errores y advertencias

### Scaling Considerations
- Procesamiento por indicador (paralelizable)
- Formato Parquet para almacenamiento eficiente
- Filtrado temprano de datos por país/año antes de transformaciones pesadas

## Configuración

### Variables de Entorno

```bash
# Rango de años a procesar
export MENTAL_HEALTH_START_YEAR="2015"
export MENTAL_HEALTH_END_YEAR="2024"

# Configuración de Airflow
export AIRFLOW_HOME="/path/to/ETL Airflow/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="/path/to/ETL Airflow/dags"
```

### Instalación

```bash
# Crear entorno virtual
python -m venv .venv
source .venv/bin/activate  # En Windows: .venv\Scripts\activate

# Instalar dependencias
pip install -r requirements.txt
```

## Ejecución con Docker (Recomendado)

Este proyecto incluye una configuración completa de Docker Compose para ejecutar Airflow en contenedores.

### Requisitos Previos

- Docker Desktop instalado y ejecutándose
- Docker Compose (incluido en Docker Desktop)

### Inicio Rápido

```bash
# 1. Crear archivo .env (opcional, usa valores por defecto si no existe)
# Las credenciales por defecto son: usuario=airflow, contraseña=airflow

# 2. Inicializar Airflow (solo la primera vez)
docker-compose up airflow-init

# 3. Iniciar todos los servicios
docker-compose up -d

# 4. Ver los logs
docker-compose logs -f

# 5. Acceder a la interfaz web
# Abre http://localhost:8080
# Usuario: airflow
# Contraseña: airflow
```

### Comandos Útiles

```bash
# Ver estado de los contenedores
docker-compose ps

# Detener todos los servicios
docker-compose down

# Detener y eliminar volúmenes (elimina la base de datos)
docker-compose down -v

# Ver logs del scheduler
docker-compose logs -f airflow-scheduler

# Ver logs del webserver
docker-compose logs -f airflow-webserver

# Ejecutar un comando dentro del contenedor
docker-compose exec airflow-webserver airflow dags list

# Ejecutar el DAG manualmente
docker-compose exec airflow-webserver airflow dags test mental_health_etl 2024-11-24
```

### Estructura de Volúmenes

Los siguientes directorios se montan como volúmenes para persistir datos:

- `./dags` → `/opt/airflow/dags` - DAGs de Airflow
- `./data` → `/opt/airflow/data` - Datos procesados y crudos
- `./scripts` → `/opt/airflow/scripts` - Scripts auxiliares
- `./logs` → `/opt/airflow/logs` - Logs de Airflow
- `./plugins` → `/opt/airflow/plugins` - Plugins de Airflow (opcional)

### Servicios Incluidos

- **postgres**: Base de datos de Airflow
- **airflow-webserver**: Interfaz web (puerto 8080)
- **airflow-scheduler**: Planificador de DAGs
- **airflow-init**: Inicialización única (crea usuario y base de datos)

## Uso (Sin Docker)

### Generar Datos de Muestra

```bash
python scripts/generate_mental_health_sample.py
```

### Ejecutar el DAG

```bash
# Probar el DAG
airflow dags test mental_health_etl 2024-01-01

# O iniciar el scheduler
airflow scheduler
```

### Visualizar Dashboard

#### Opción 1: Dashboard Streamlit (Recomendado)

El dashboard Streamlit es interactivo y se conecta directamente a la base de datos PostgreSQL.

**Requisitos:**
- PostgreSQL debe estar corriendo (con Docker Compose)
- El puerto 5432 debe estar expuesto (ya configurado en `docker-compose.yml`)
- Los datos deben estar cargados en la base de datos (ejecuta el DAG primero)

**Ejecutar:**

```bash
# Instalar streamlit si no está instalado
pip install streamlit

# Ejecutar el dashboard
streamlit run dashboard/streamlit_app.py
```

El dashboard estará disponible en `http://localhost:8501`

**Características:**
- ✅ Conexión directa a PostgreSQL
- ✅ Filtros interactivos (años, países, indicadores)
- ✅ 5 visualizaciones interactivas con Plotly
- ✅ KPIs en tiempo real
- ✅ Tablas de datos detalladas
- ✅ Actualización automática de datos

#### Opción 2: Dashboard Jupyter Notebook

1. Abre `dashboard/mental_health_dashboard.ipynb` en Jupyter/VS Code
2. Asegúrate de usar el kernel del entorno virtual (`.venv/bin/python`)
3. Ejecuta todas las celdas

## Visualizaciones del Dashboard

1. **KPIs Principales**: Tasas promedio de suicidio, prevalencia de depresión, cobertura de servicios
2. **Tendencias Temporales**: Evolución de indicadores clave a lo largo del tiempo
3. **Comparación de Países**: Ranking de tasas de suicidio por país
4. **Correlación Cobertura-Depresión**: Relación entre servicios disponibles y prevalencia
5. **Evolución de Cobertura**: Tendencias históricas de acceso a servicios
6. **Índice de Riesgo**: Ranking combinado de países por múltiples indicadores

## Exportar a Otros Visualizadores

Si prefieres usar **Power BI**, **Looker Studio**, **Tableau Public**, o **Excel/Sheets**, puedes exportar los datos procesados:

### Opción 1: Desde el Notebook

1. Abre `dashboard/mental_health_dashboard.ipynb`
2. Ejecuta la celda de exportación (después de cargar los datos)
3. Los archivos se guardarán en `data/export/`

### Opción 2: Script Independiente

```bash
python scripts/export_to_visualizers.py
```

### Formatos Exportados

- **CSV**: `mental_health_*.csv` (compatible con Looker Studio, Tableau, Excel)
- **Excel**: `mental_health_data.xlsx` con 4 hojas (compatible con Power BI, Excel, Sheets)
- **JSON**: `mental_health_clean.json` (para herramientas que requieren JSON)

### Instrucciones por Herramienta

**Power BI**:
1. Abre Power BI Desktop
2. Get Data > Excel o CSV
3. Selecciona `mental_health_data.xlsx` o cualquier CSV
4. Crea tus visualizaciones

**Looker Studio**:
1. Ve a https://datastudio.google.com
2. Create > Data Source > Upload
3. Sube los archivos CSV o conecta a Google Sheets

**Tableau Public**:
1. Abre Tableau Public
2. Connect > Text file
3. Selecciona los archivos CSV
4. Arrastra campos al canvas

**Excel/Sheets**:
- Excel: Abre directamente `mental_health_data.xlsx`
- Sheets: File > Import > Upload `mental_health_data.xlsx`

## Referencias

- [WHO Global Health Observatory API](https://ghoapi.azureedge.net/api)
- [WHO Mental Health Data](https://www.who.int/data/gho/data/themes/mental-health)

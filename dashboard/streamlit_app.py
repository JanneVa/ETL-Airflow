"""
Dashboard Streamlit para visualizar datos de salud mental de la OMS (GHO API).

Este dashboard se conecta a la base de datos PostgreSQL y muestra visualizaciones
de los datos procesados por el pipeline ETL de Airflow.
"""

import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine, text
import psycopg2
from pathlib import Path

# Configuración de la página con modo oscuro
st.set_page_config(
    page_title="Dashboard de Salud Mental - OMS",
    page_icon="",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Aplicar tema oscuro con CSS personalizado
st.markdown("""
<style>
    .stApp {
        background-color: #0E1117;
        color: #FAFAFA;
    }
    .stSidebar {
        background-color: #262730;
    }
    h1, h2, h3, h4, h5, h6 {
        color: #FAFAFA !important;
    }
    .stMetric {
        background-color: #262730;
        padding: 1rem;
        border-radius: 0.5rem;
    }
    .stMetric label {
        color: #FAFAFA !important;
    }
    .stMetric [data-testid="stMetricValue"] {
        color: #FAFAFA !important;
    }
</style>
""", unsafe_allow_html=True)

# Paleta de colores pasteles para modo oscuro
COLOR_PALETTE = {
    # Colores pasteles para categorías (cualitativos)
    "categorical": [
        "#FFB6C1",  # Rosa pastel
        "#B0E0E6",  # Azul cielo pastel
        "#DDA0DD",  # Ciruela pastel
        "#98D8C8",  # Verde menta pastel
        "#F0E68C",  # Caqui pastel
        "#FFDAB9",  # Melocotón pastel
        "#E6E6FA",  # Lavanda pastel
        "#FFE4E1",  # Rosa claro pastel
    ],
    "categorical_bold": [
        "#FF69B4",  # Rosa medio
        "#87CEEB",  # Azul cielo
        "#BA55D3",  # Orquídea medio
        "#7FCDCD",  # Turquesa medio
        "#FFD700",  # Dorado
        "#FFA07A",  # Salmón claro
        "#9370DB",  # Púrpura medio
        "#FFB347",  # Naranja pastel
    ],
    
    # Colores pasteles secuenciales (para valores numéricos)
    "sequential_blue": ["#E3F2FD", "#BBDEFB", "#90CAF9", "#64B5F6", "#42A5F5", "#2196F3", "#1E88E5", "#1976D2"],
    "sequential_green": ["#E8F5E9", "#C8E6C9", "#A5D6A7", "#81C784", "#66BB6A", "#4CAF50", "#43A047", "#388E3C"],
    "sequential_purple": ["#F3E5F5", "#E1BEE7", "#CE93D8", "#BA68C8", "#AB47BC", "#9C27B0", "#8E24AA", "#7B1FA2"],
    "sequential_orange": ["#FFF3E0", "#FFE0B2", "#FFCC80", "#FFB74D", "#FFA726", "#FF9800", "#FB8C00", "#F57C00"],
    "sequential_teal": ["#E0F2F1", "#B2DFDB", "#80CBC4", "#4DB6AC", "#26A69A", "#009688", "#00897B", "#00796B"],
    
    # Colores pasteles específicos para indicadores
    "suicide_rate": "#FFB6C1",  # Rosa pastel suave
    "depression_prevalence": "#B0E0E6",  # Azul cielo pastel
    "anxiety_prevalence": "#FFDAB9",  # Melocotón pastel
    "mental_health_coverage": "#98D8C8",  # Verde menta pastel
    
    # Colores para heatmaps (pasteles)
    "heatmap": px.colors.sequential.Viridis,
    "heatmap_blue": ["#E3F2FD", "#BBDEFB", "#90CAF9", "#64B5F6", "#42A5F5", "#2196F3"],
    "heatmap_green": ["#E8F5E9", "#C8E6C9", "#A5D6A7", "#81C784", "#66BB6A", "#4CAF50"],
    "heatmap_purple": ["#F3E5F5", "#E1BEE7", "#CE93D8", "#BA68C8", "#AB47BC", "#9C27B0"],
}

# Título principal
st.title(" Dashboard de Salud Mental - OMS (GHO API)")
st.markdown("Visualización de datos de salud mental procesados por el pipeline ETL de Airflow")

# Configuración de conexión a la base de datos
@st.cache_resource
def get_db_connection():
    """Crea una conexión a la base de datos PostgreSQL."""
    # Credenciales de la base de datos
    DB_CONFIG = {
        "host": "localhost",
        "port": 5432,
        "database": "mental_health_data",
        "user": "airflow",
        "password": "airflow"
    }
    
    conn_uri = (
        f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )
    
    engine = create_engine(conn_uri, pool_pre_ping=True)
    return engine, conn_uri

@st.cache_data
def get_db_uri():
    """Obtiene el URI de conexión a la base de datos."""
    DB_CONFIG = {
        "host": "localhost",
        "port": 5432,
        "database": "mental_health_data",
        "user": "airflow",
        "password": "airflow"
    }
    
    conn_uri = (
        f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )
    return conn_uri

@st.cache_data(ttl=300)  # Cache por 5 minutos
def load_data_from_db(table_name: str, conn_uri: str):
    """Carga datos de una tabla específica de la base de datos."""
    try:
        query = f"SELECT * FROM {table_name}"
        # Usar psycopg2 directamente para evitar problemas de compatibilidad
        # Parsear el URI para obtener los parámetros de conexión
        import re
        match = re.match(r'postgresql\+psycopg2://([^:]+):([^@]+)@([^:]+):(\d+)/(.+)', conn_uri)
        if match:
            user, password, host, port, database = match.groups()
            conn = psycopg2.connect(
                host=host,
                port=int(port),
                database=database,
                user=user,
                password=password
            )
            df = pd.read_sql(query, con=conn)
            conn.close()
            return df
        else:
            # Fallback: intentar con el URI string directamente
            conn_uri_for_pandas = conn_uri.replace("postgresql+psycopg2://", "postgresql://")
            df = pd.read_sql(query, con=conn_uri_for_pandas)
            return df
    except Exception as e:
        st.error(f"Error al cargar datos de {table_name}: {str(e)}")
        return pd.DataFrame()

# Sidebar para filtros
st.sidebar.header(" Filtros")

# Conectar a la base de datos
try:
    engine, conn_uri = get_db_connection()
    db_uri = get_db_uri()
    
    # Cargar datos usando el URI string
    df_clean = load_data_from_db("mental_health_clean", db_uri)
    df_country_year = load_data_from_db("mental_health_country_year", db_uri)
    df_country = load_data_from_db("mental_health_country", db_uri)
    df_yearly = load_data_from_db("mental_health_yearly", db_uri)
    
    if df_clean.empty and df_country_year.empty and df_country.empty and df_yearly.empty:
        st.warning(" No hay datos en la base de datos. Ejecuta el DAG de Airflow primero para cargar datos.")
        st.stop()
    
    # Filtros en el sidebar
    if not df_clean.empty:
        available_years = sorted(df_clean["year"].dropna().unique(), reverse=True)
        selected_years = st.sidebar.multiselect(
            "Años",
            options=available_years,
            default=available_years[:5] if len(available_years) >= 5 else available_years
        )
        
        available_countries = sorted(df_clean["country_code"].dropna().unique())
        selected_countries = st.sidebar.multiselect(
            "Países",
            options=available_countries,
            default=available_countries[:10] if len(available_countries) >= 10 else available_countries
        )
        
        available_indicators = sorted(df_clean["indicator_name"].dropna().unique())
        selected_indicators = st.sidebar.multiselect(
            "Indicadores",
            options=available_indicators,
            default=available_indicators
        )
        
        # Aplicar filtros
        if selected_years:
            df_clean = df_clean[df_clean["year"].isin(selected_years)]
        if selected_countries:
            df_clean = df_clean[df_clean["country_code"].isin(selected_countries)]
        if selected_indicators:
            df_clean = df_clean[df_clean["indicator_name"].isin(selected_indicators)]
    
    # KPIs principales (basados en el notebook)
    st.header(" Indicadores Clave (KPIs)")
    
    if not df_clean.empty:
        # Calcular KPIs como en el notebook
        total_records = len(df_clean)
        countries_count = df_clean["country_code"].nunique()
        latest_year = df_clean["year"].max()
        
        # Calcular promedios más recientes
        latest_data = df_clean[df_clean["year"] == latest_year]
        avg_suicide = latest_data[latest_data["indicator_name"] == "suicide_rate"]["value"].mean()
        avg_depression = latest_data[latest_data["indicator_name"] == "depression_prevalence"]["value"].mean()
        avg_coverage = latest_data[latest_data["indicator_name"] == "mental_health_coverage"]["value"].mean()
        
        # Mostrar KPIs en columnas
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric(
                "Países Analizados",
                f"{countries_count}",
                help="Número total de países con datos"
            )
        
        with col2:
            st.metric(
                "Tasa Promedio de Suicidio",
                f"{avg_suicide:.2f}" if not pd.isna(avg_suicide) else "N/A",
                help=f"Por 100,000 habitantes ({latest_year})"
            )
        
        with col3:
            st.metric(
                "Prevalencia Promedio de Depresión",
                f"{avg_depression:.2f}%" if not pd.isna(avg_depression) else "N/A",
                help=f"Porcentaje de población ({latest_year})"
            )
        
        with col4:
            st.metric(
                "Cobertura Promedio de Servicios",
                f"{avg_coverage:.1f}%" if not pd.isna(avg_coverage) else "N/A",
                help=f"Porcentaje de cobertura ({latest_year})"
            )
        
        # Información adicional
        st.caption(f"📅 Datos del año más reciente: {int(latest_year)} | Total de registros: {total_records:,}")
    else:
        st.warning("No hay datos disponibles para calcular KPIs")
    
    st.divider()
    
    # Visualizaciones
    if not df_clean.empty:
        st.header(" Visualizaciones")
        
        # 1. Tendencia temporal: Evolución de indicadores clave (exacto del notebook)
        st.subheader("1. Tendencias de Salud Mental (Promedio Regional)")
        if not df_yearly.empty:
            # Filtrar solo los indicadores clave (exacto del notebook)
            trend_data = df_yearly[df_yearly["indicator_name"].isin([
                "suicide_rate", 
                "depression_prevalence", 
                "anxiety_prevalence"
            ])]
            
            if not trend_data.empty:
                # Mapeo de colores pasteles (verde para suicidio, rosa para depresión, azul para ansiedad)
                color_map = {
                    "suicide_rate": "#90EE90",  # Verde pastel
                    "depression_prevalence": "#FFB6C1",  # Rosa pastel
                    "anxiety_prevalence": "#87CEEB"  # Azul cielo pastel
                }
                
                # Exacto del notebook con colores pasteles
                trend_fig = px.line(
                    trend_data,
                    x="year",
                    y="value_mean",
                    color="indicator_name",
                    markers=True,
                    title="Tendencias de salud mental (promedio regional)",
                    labels={"year": "Año", "value_mean": "Valor promedio", "indicator_name": "Indicador"},
                    color_discrete_map=color_map  # Aplicar colores pasteles
                )
                trend_fig.update_layout(
                    legend_title_text="Indicador",
                    height=500,
                    plot_bgcolor='rgba(0,0,0,0)',  # Transparente para modo oscuro
                    paper_bgcolor='rgba(0,0,0,0)',  # Transparente para modo oscuro
                    font=dict(color='#FAFAFA'),  # Texto blanco
                    xaxis=dict(gridcolor='rgba(255,255,255,0.1)'),
                    yaxis=dict(gridcolor='rgba(255,255,255,0.1)')
                )
                
                st.plotly_chart(trend_fig, use_container_width=True, theme="streamlit")
        
        # 2. Comparación de países: Tasa de suicidio más reciente (exacto del notebook)
        st.subheader("2. Tasa de Suicidio por País")
        if not df_country_year.empty and "suicide_rate" in df_country_year.columns:
            # Exacto del notebook
            latest_suicide = (
                df_country_year[df_country_year["year"] == latest_year]
                .dropna(subset=["suicide_rate"])
                .sort_values("suicide_rate", ascending=False)
            )
            
            if len(latest_suicide) > 0:
                # Exacto del notebook pero con colores pasteles
                suicide_fig = px.bar(
                    latest_suicide,
                    x="country_code",
                    y="suicide_rate",
                    title=f"Tasa de suicidio por país ({int(latest_year)})",
                    labels={"country_code": "País", "suicide_rate": "Tasa por 100,000 hab."},
                    color="suicide_rate",
                    color_continuous_scale=COLOR_PALETTE["sequential_orange"],  # Naranja pastel en lugar de "Reds"
                )
                suicide_fig.update_coloraxes(colorbar_title="Tasa")
                suicide_fig.update_layout(
                    height=500,
                    plot_bgcolor='rgba(0,0,0,0)',  # Transparente para modo oscuro
                    paper_bgcolor='rgba(0,0,0,0)',  # Transparente para modo oscuro
                    font=dict(color='#FAFAFA'),  # Texto blanco
                    xaxis=dict(gridcolor='rgba(255,255,255,0.1)'),
                    yaxis=dict(gridcolor='rgba(255,255,255,0.1)')
                )
                st.plotly_chart(suicide_fig, use_container_width=True, theme="streamlit")
        
        # 3. Correlación: Cobertura de servicios vs. Prevalencia de depresión (Versión creativa)
        st.subheader("3. Cobertura de Servicios vs. Prevalencia de Depresión")
        if not df_country_year.empty and "mental_health_coverage" in df_country_year.columns and "depression_prevalence" in df_country_year.columns:
            coverage_depression = df_country_year[
                df_country_year["year"] == latest_year
            ].dropna(subset=["mental_health_coverage", "depression_prevalence"])
            
            if len(coverage_depression) > 0:
                # Versión creativa: Gráfico de burbujas con líneas de tendencia y áreas
                correlation_fig = go.Figure()
                
                # Agregar línea de tendencia
                x_vals = coverage_depression["mental_health_coverage"].values
                y_vals = coverage_depression["depression_prevalence"].values
                z = np.polyfit(x_vals, y_vals, 1)
                p = np.poly1d(z)
                x_trend = np.linspace(x_vals.min(), x_vals.max(), 100)
                y_trend = p(x_trend)
                
                # Área de confianza (sombreada)
                correlation_fig.add_trace(go.Scatter(
                    x=x_trend,
                    y=y_trend + 0.3,
                    mode='lines',
                    name='Límite superior',
                    line=dict(width=0),
                    showlegend=False,
                    hoverinfo='skip'
                ))
                correlation_fig.add_trace(go.Scatter(
                    x=x_trend,
                    y=y_trend - 0.3,
                    mode='lines',
                    name='Límite inferior',
                    line=dict(width=0),
                    fill='tonexty',
                    fillcolor='rgba(176, 224, 230, 0.2)',  # Azul cielo pastel transparente
                    showlegend=False,
                    hoverinfo='skip'
                ))
                
                # Línea de tendencia
                correlation_fig.add_trace(go.Scatter(
                    x=x_trend,
                    y=y_trend,
                    mode='lines',
                    name='Tendencia',
                    line=dict(color='#87CEEB', width=3, dash='dash'),
                    showlegend=True
                ))
                
                # Burbujas por país con tamaño según tasa de suicidio
                sizes = coverage_depression["suicide_rate"].values if "suicide_rate" in coverage_depression.columns else [20] * len(coverage_depression)
                sizes = (sizes - min(sizes)) / (max(sizes) - min(sizes)) * 30 + 15  # Normalizar tamaños
                
                for idx, row in coverage_depression.iterrows():
                    correlation_fig.add_trace(go.Scatter(
                        x=[row["mental_health_coverage"]],
                        y=[row["depression_prevalence"]],
                        mode='markers+text',
                        name=row["country_code"],
                        text=row["country_code"],
                        textposition="top center",
                        marker=dict(
                            size=sizes[idx] if idx < len(sizes) else 20,
                            color=COLOR_PALETTE["categorical"][idx % len(COLOR_PALETTE["categorical"])],
                            line=dict(width=2, color='#FAFAFA'),
                            opacity=0.8
                        ),
                        showlegend=False,
                        hovertemplate=f"<b>{row['country_code']}</b><br>" +
                                     f"Cobertura: {row['mental_health_coverage']:.1f}%<br>" +
                                     f"Depresión: {row['depression_prevalence']:.2f}%<br>" +
                                     f"Suicidio: {row.get('suicide_rate', 'N/A')}<extra></extra>"
                    ))
                
                correlation_fig.update_layout(
                    title="Cobertura de servicios vs. Prevalencia de depresión (con tendencia)",
                    xaxis_title="Cobertura de servicios (%)",
                    yaxis_title="Prevalencia de depresión (%)",
                    height=600,
                    plot_bgcolor='rgba(0,0,0,0)',
                    paper_bgcolor='rgba(0,0,0,0)',
                    font=dict(color='#FAFAFA'),
                    xaxis=dict(gridcolor='rgba(255,255,255,0.1)'),
                    yaxis=dict(gridcolor='rgba(255,255,255,0.1)'),
                    hovermode='closest'
                )
                st.plotly_chart(correlation_fig, use_container_width=True, theme="streamlit")
        
        # 4. Evolución de la Cobertura (Versión creativa: Área apilada con línea)
        st.subheader("4. Evolución de la Cobertura de Servicios de Salud Mental")
        if not df_yearly.empty:
            coverage_trend = df_yearly[df_yearly["indicator_name"] == "mental_health_coverage"]
            if len(coverage_trend) > 0:
                # Versión creativa: Gráfico de área con línea y anotaciones
                coverage_fig = go.Figure()
                
                # Área sombreada
                coverage_fig.add_trace(go.Scatter(
                    x=coverage_trend["year"],
                    y=coverage_trend["value_mean"],
                    fill='tozeroy',
                    mode='lines',
                    name='Cobertura',
                    line=dict(color='#98D8C8', width=3),
                    fillcolor='rgba(152, 216, 200, 0.3)',  # Verde menta pastel transparente
                    hovertemplate='<b>Año:</b> %{x}<br><b>Cobertura:</b> %{y:.1f}%<br><b>Países:</b> %{customdata}<extra></extra>',
                    customdata=coverage_trend["countries_count"]
                ))
                
                # Línea principal más gruesa
                coverage_fig.add_trace(go.Scatter(
                    x=coverage_trend["year"],
                    y=coverage_trend["value_mean"],
                    mode='lines+markers+text',
                    name='Tendencia',
                    line=dict(color='#98D8C8', width=4),
                    marker=dict(size=10, color='#98D8C8', line=dict(width=2, color='#FAFAFA')),
                    text=coverage_trend["countries_count"].astype(str) + " países",
                    textposition="top center",
                    textfont=dict(color='#FAFAFA', size=10),
                    showlegend=False
                ))
                
                # Anotación para el valor máximo
                max_idx = coverage_trend["value_mean"].idxmax()
                max_year = coverage_trend.loc[max_idx, "year"]
                max_value = coverage_trend.loc[max_idx, "value_mean"]
                coverage_fig.add_annotation(
                    x=max_year,
                    y=max_value,
                    text=f"Máximo: {max_value:.1f}%",
                    showarrow=True,
                    arrowhead=2,
                    arrowcolor='#98D8C8',
                    bgcolor='rgba(152, 216, 200, 0.8)',
                    bordercolor='#FAFAFA',
                    borderwidth=1,
                    font=dict(color='#0E1117', size=11, family="Arial Black")
                )
                
                coverage_fig.update_layout(
                    title="Evolución de la cobertura de servicios de salud mental",
                    xaxis_title="Año",
                    yaxis_title="Cobertura promedio (%)",
                    height=550,
                    plot_bgcolor='rgba(0,0,0,0)',
                    paper_bgcolor='rgba(0,0,0,0)',
                    font=dict(color='#FAFAFA'),
                    xaxis=dict(gridcolor='rgba(255,255,255,0.1)', showgrid=True),
                    yaxis=dict(gridcolor='rgba(255,255,255,0.1)', showgrid=True),
                    hovermode='x unified'
                )
                st.plotly_chart(coverage_fig, use_container_width=True, theme="streamlit")
        
        # 5. Índice de Riesgo (Versión creativa: Gráfico de barras horizontales con segmentos)
        st.subheader("5. Índice de Riesgo de Salud Mental por País")
        if not df_country.empty:
            country_summary = df_country[df_country["indicator_name"] == "suicide_rate"].merge(
                df_country[df_country["indicator_name"] == "depression_prevalence"][["country_code", "value_mean"]],
                on="country_code",
                suffixes=("_suicide", "_depression"),
            ).merge(
                df_country[df_country["indicator_name"] == "mental_health_coverage"][["country_code", "value_mean"]],
                on="country_code",
            ).rename(columns={"value_mean": "coverage"})
            
            if len(country_summary) > 0:
                country_summary["risk_score"] = (
                    country_summary["value_mean_suicide"] * 0.4
                    + country_summary["value_mean_depression"] * 0.4
                    - country_summary["coverage"] * 0.2
                )
                country_summary = country_summary.sort_values("risk_score", ascending=False).head(15)
                
                # Versión creativa: Gráfico de barras horizontales con segmentos de colores
                risk_fig = go.Figure()
                
                # Crear barras segmentadas mostrando componentes del riesgo
                for idx, row in country_summary.iterrows():
                    suicide_contrib = row["value_mean_suicide"] * 0.4
                    depression_contrib = row["value_mean_depression"] * 0.4
                    coverage_contrib = -row["coverage"] * 0.2
                    
                    # Segmento de suicidio (naranja pastel)
                    risk_fig.add_trace(go.Bar(
                        name='Contribución Suicidio',
                        x=[suicide_contrib],
                        y=[row["country_code"]],
                        orientation='h',
                        marker=dict(color='#FFDAB9', line=dict(width=0)),
                        showlegend=(idx == country_summary.index[0]),
                        hovertemplate=f"<b>{row['country_code']}</b><br>Suicidio: {suicide_contrib:.2f}<extra></extra>"
                    ))
                    
                    # Segmento de depresión (rosa pastel)
                    risk_fig.add_trace(go.Bar(
                        name='Contribución Depresión',
                        x=[depression_contrib],
                        y=[row["country_code"]],
                        orientation='h',
                        marker=dict(color='#FFB6C1', line=dict(width=0)),
                        base=[suicide_contrib],
                        showlegend=(idx == country_summary.index[0]),
                        hovertemplate=f"<b>{row['country_code']}</b><br>Depresión: {depression_contrib:.2f}<extra></extra>"
                    ))
                    
                    # Segmento de cobertura (negativo, verde pastel)
                    risk_fig.add_trace(go.Bar(
                        name='Reducción por Cobertura',
                        x=[coverage_contrib],
                        y=[row["country_code"]],
                        orientation='h',
                        marker=dict(color='#98D8C8', line=dict(width=0)),
                        base=[suicide_contrib + depression_contrib],
                        showlegend=(idx == country_summary.index[0]),
                        hovertemplate=f"<b>{row['country_code']}</b><br>Cobertura: {coverage_contrib:.2f}<extra></extra>"
                    ))
                    
                    # Línea indicadora del riesgo total
                    risk_fig.add_trace(go.Scatter(
                        x=[row["risk_score"]],
                        y=[row["country_code"]],
                        mode='markers',
                        marker=dict(symbol='diamond', size=12, color='#FAFAFA', line=dict(width=2, color='#FF8C00')),
                        name='Riesgo Total',
                        showlegend=(idx == country_summary.index[0]),
                        hovertemplate=f"<b>{row['country_code']}</b><br>Riesgo Total: {row['risk_score']:.2f}<extra></extra>"
                    ))
                
                risk_fig.update_layout(
                    title="Índice de riesgo de salud mental por país (desglose de componentes)",
                    xaxis_title="Puntuación de Riesgo",
                    yaxis_title="País",
                    barmode='stack',
                    height=700,
                    plot_bgcolor='rgba(0,0,0,0)',
                    paper_bgcolor='rgba(0,0,0,0)',
                    font=dict(color='#FAFAFA'),
                    xaxis=dict(gridcolor='rgba(255,255,255,0.1)'),
                    yaxis=dict(gridcolor='rgba(255,255,255,0.1)', categoryorder='total ascending'),
                    legend=dict(
                        orientation="h",
                        yanchor="bottom",
                        y=1.02,
                        xanchor="right",
                        x=1
                    )
                )
                st.plotly_chart(risk_fig, use_container_width=True, theme="streamlit")
        
        # Tabla de datos
        st.divider()
        st.header(" Datos Detallados")
        
        tab1, tab2, tab3, tab4 = st.tabs([
            "Datos Completos",
            "Por País y Año",
            "Por País",
            "Por Año"
        ])
        
        with tab1:
            st.dataframe(df_clean, use_container_width=True, height=400)
        
        with tab2:
            if not df_country_year.empty:
                st.dataframe(df_country_year, use_container_width=True, height=400)
            else:
                st.info("No hay datos disponibles")
        
        with tab3:
            if not df_country.empty:
                st.dataframe(df_country, use_container_width=True, height=400)
            else:
                st.info("No hay datos disponibles")
        
        with tab4:
            if not df_yearly.empty:
                st.dataframe(df_yearly, use_container_width=True, height=400)
            else:
                st.info("No hay datos disponibles")
    
    else:
        st.warning("No hay datos disponibles para mostrar. Ejecuta el DAG de Airflow primero.")

except Exception as e:
    st.error(f"Error al conectar con la base de datos: {str(e)}")
    st.info("""
    **Solución:**
    1. Asegúrate de que PostgreSQL esté corriendo
    2. Verifica que el puerto 5432 esté expuesto (configurado en docker-compose.yml)
    3. Ejecuta el DAG de Airflow para cargar datos en la base de datos
    """)


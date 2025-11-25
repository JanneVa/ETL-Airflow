"""Genera archivos de muestra para probar el dashboard de salud mental sin correr Airflow."""
from pathlib import Path

import numpy as np
import pandas as pd
import pendulum

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

# Datos de muestra basados en estadísticas reales de salud mental
sample_countries = ["MEX", "USA", "CAN", "BRA", "ARG", "COL", "CHL", "PER"]
years = list(range(2015, 2025))

sample_records = []
for country in sample_countries:
    for year in years:
        # Simular tasas de suicidio (por 100,000 habitantes)
        base_suicide = 8.0 if country == "MEX" else 12.0
        suicide_rate = base_suicide + (year - 2015) * 0.2 + np.random.normal(0, 1)
        
        # Prevalencia de depresión (%)
        base_depression = 4.5 if country == "MEX" else 5.5
        depression = base_depression + (year - 2015) * 0.1 + np.random.normal(0, 0.5)
        
        # Prevalencia de ansiedad (%)
        base_anxiety = 3.8 if country == "MEX" else 4.5
        anxiety = base_anxiety + (year - 2015) * 0.08 + np.random.normal(0, 0.4)
        
        # Cobertura de servicios de salud mental (%)
        base_coverage = 25.0 if country == "MEX" else 45.0
        coverage = base_coverage + (year - 2015) * 1.5 + np.random.normal(0, 2)
        
        sample_records.extend([
            {
                "indicator_code": "MH_12",
                "indicator_name": "suicide_rate",
                "country_code": country,
                "country_name": country,
                "year": year,
                "value": max(0, suicide_rate),
                "dim1": None,
                "dim2": None,
            },
            {
                "indicator_code": "MH_1",
                "indicator_name": "depression_prevalence",
                "country_code": country,
                "country_name": country,
                "year": year,
                "value": max(0, depression),
                "dim1": None,
                "dim2": None,
            },
            {
                "indicator_code": "MH_2",
                "indicator_name": "anxiety_prevalence",
                "country_code": country,
                "country_name": country,
                "year": year,
                "value": max(0, anxiety),
                "dim1": None,
                "dim2": None,
            },
            {
                "indicator_code": "MH_3",
                "indicator_name": "mental_health_coverage",
                "country_code": country,
                "country_name": country,
                "year": year,
                "value": min(100, max(0, coverage)),
                "dim1": None,
                "dim2": None,
            },
        ])

df = pd.DataFrame(sample_records)

# Agregaciones por país y año
country_year_pivot = df.pivot_table(
    index=["country_code", "year"],
    columns="indicator_name",
    values="value",
    aggfunc="mean",
).reset_index()

# Agregaciones por país
country_metrics = (
    df.groupby(["country_code", "indicator_name"])
    .agg(
        value_mean=("value", "mean"),
        value_latest=("value", lambda x: x.iloc[-1] if len(x) > 0 else None),
        years_available=("year", "nunique"),
    )
    .reset_index()
)

# Agregaciones por año
yearly_metrics = (
    df.groupby(["year", "indicator_name"])
    .agg(
        value_mean=("value", "mean"),
        value_median=("value", "median"),
        countries_count=("country_code", "nunique"),
    )
    .reset_index()
)

# Guardar archivos
df.to_parquet(PROCESSED_DIR / "mental_health_clean.parquet", index=False)
country_year_pivot.to_parquet(PROCESSED_DIR / "mental_health_country_year.parquet", index=False)
country_metrics.to_parquet(PROCESSED_DIR / "mental_health_country.parquet", index=False)
yearly_metrics.to_parquet(PROCESSED_DIR / "mental_health_yearly.parquet", index=False)

print("Archivos de muestra de salud mental listos en data/processed")


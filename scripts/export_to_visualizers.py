"""Script para exportar datos procesados a formatos compatibles con otros visualizadores.

Formato de salida:
- CSV: Para Looker Studio, Tableau Public, Excel/Sheets
- Excel: Para Power BI, Excel, Google Sheets
- JSON: Para herramientas que requieren JSON
"""
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
EXPORT_DIR = PROJECT_ROOT / "data" / "export"

EXPORT_DIR.mkdir(parents=True, exist_ok=True)

# Cargar datos procesados
print(" Cargando datos procesados...")
clean_path = PROCESSED_DIR / "mental_health_clean.parquet"
country_year_path = PROCESSED_DIR / "mental_health_country_year.parquet"
country_path = PROCESSED_DIR / "mental_health_country.parquet"
yearly_path = PROCESSED_DIR / "mental_health_yearly.parquet"

for required_file in (clean_path, country_year_path, country_path, yearly_path):
    if not required_file.exists():
        raise FileNotFoundError(
            f"Falta el archivo: {required_file}\n"
            "Ejecuta primero el DAG o `python scripts/generate_mental_health_sample.py`"
        )

df = pd.read_parquet(clean_path)
country_year_df = pd.read_parquet(country_year_path)
country_df = pd.read_parquet(country_path)
yearly_df = pd.read_parquet(yearly_path)

print(f"Datos cargados: {len(df)} registros\n")

# 1. Exportar a CSV
print(" Exportando a CSV...")
df.to_csv(EXPORT_DIR / "mental_health_clean.csv", index=False, encoding="utf-8-sig")
country_year_df.to_csv(EXPORT_DIR / "mental_health_country_year.csv", index=False, encoding="utf-8-sig")
country_df.to_csv(EXPORT_DIR / "mental_health_country.csv", index=False, encoding="utf-8-sig")
yearly_df.to_csv(EXPORT_DIR / "mental_health_yearly.csv", index=False, encoding="utf-8-sig")
print("    CSV exportados (compatible con Looker Studio, Tableau, Excel)")

# 2. Exportar a Excel
try:
    print("\n Exportando a Excel...")
    with pd.ExcelWriter(EXPORT_DIR / "mental_health_data.xlsx", engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="Datos Completos", index=False)
        country_year_df.to_excel(writer, sheet_name="Por País y Año", index=False)
        country_df.to_excel(writer, sheet_name="Por País", index=False)
        yearly_df.to_excel(writer, sheet_name="Por Año", index=False)
    print("    Excel exportado (compatible con Power BI, Excel, Sheets)")
except ImportError:
    print("     Para exportar a Excel, instala: pip install openpyxl")

# 3. Exportar a JSON
print("\n Exportando a JSON...")
df.to_json(EXPORT_DIR / "mental_health_clean.json", orient="records", date_format="iso", indent=2)
print("    JSON exportado")

print(f"\n Archivos exportados en: {EXPORT_DIR}")
print("\n" + "=" * 60)
print("INSTRUCCIONES POR HERRAMIENTA:")
print("=" * 60)

print("\n POWER BI:")
print("   1. Abre Power BI Desktop")
print("   2. Get Data > Excel/CSV")
print("   3. Selecciona 'mental_health_data.xlsx' o cualquier CSV")
print("   4. Crea tus visualizaciones")

print("\n LOOKER STUDIO (Google Data Studio):")
print("   1. Ve a https://datastudio.google.com")
print("   2. Create > Data Source")
print("   3. Upload > Selecciona los archivos CSV")
print("   4. O conecta a Google Sheets (sube el Excel primero)")

print("\n TABLEAU PUBLIC:")
print("   1. Abre Tableau Public")
print("   2. Connect > Text file")
print("   3. Selecciona los archivos CSV")
print("   4. Arrastra campos al canvas para crear visualizaciones")

print("\n EXCEL / GOOGLE SHEETS:")
print("   • Excel: Abre directamente 'mental_health_data.xlsx'")
print("   • Sheets: File > Import > Upload 'mental_health_data.xlsx'")

print("\n" + "=" * 60)


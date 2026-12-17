"""Fase 0.5: crea trusted/urbano a partir de raw/urbano (lo que lee la práctica 15).

No limpia nada (eso lo hace el ETL). Solo elige qué subcarpeta de raw va a cada tabla
y, en calidad del aire, pone los nombres de columna que pide el enunciado.
raw no se toca. Se puede ejecutar varias veces: sobrescribe los mismos ficheros.
"""
import os
from pathlib import Path

import pyarrow.parquet as pq
from dotenv import load_dotenv
from pyarrow import fs

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

BUCKET = os.getenv("S3_BUCKET", "datalake")
S3 = fs.S3FileSystem(
    endpoint_override=os.getenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000"),
    access_key="admin",
    secret_key=os.environ["MINIO_PASSWORD"],
)

# origen en raw/urbano -> (destino en trusted/urbano, columnas a renombrar)
TABLAS = {
    "trafico/espiras": ("trafico/espiras", {}),
    "calidad_aire/estaciones": ("calidad_aire", {"nombre": "estacion", "fecha_carg": "timestamp"}),
    "meteo/aemet": ("meteo", {}),
}

for origen, (destino, renombrar) in TABLAS.items():
    base = f"{BUCKET}/raw/urbano/{origen}"
    ficheros = sorted(
        f.path for f in S3.get_file_info(fs.FileSelector(base, recursive=True))
        if f.is_file and f.path.endswith(".parquet")
    )
    if not ficheros:
        raise SystemExit(f"No hay ficheros Parquet en {base}")
    for ruta in ficheros:
        with S3.open_input_file(ruta) as f:
            tabla = pq.ParquetFile(f).read()
        tabla = tabla.rename_columns([renombrar.get(c, c) for c in tabla.column_names])
        salida = f"{BUCKET}/trusted/urbano/{destino}" + ruta[len(base):]
        pq.write_table(tabla, salida, filesystem=S3)
    print(f"raw/urbano/{origen}  ->  trusted/urbano/{destino}  ({len(ficheros)} ficheros)")

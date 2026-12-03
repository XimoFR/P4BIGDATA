"""Sube a la zona raw las capturas del recolector y el histórico de aire.

Respeta las carpetas de data/raw y es incremental: los ficheros que ya están en raw
no se vuelven a subir ni se sobrescriben.

Excepción: _registro/ejecuciones.csv. El recolector solo le añade líneas al final, así
que se actualiza cuando el local es más grande que el subido.
"""
import os
from pathlib import Path

import boto3
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

BUCKET = "datalake"
PREFIJO = "raw/urbano"
ORIGEN = Path("data/raw")
# Carpetas del recolector (data/raw/nifi es la ampliación del Bloque 1 y no se sube)
CARPETAS = ["trafico", "calidad_aire", "meteo"]
REGISTRO = ORIGEN / "_registro" / "ejecuciones.csv"

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

# Lo que ya hay en raw: {clave: tamaño}
existentes = {}
for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIJO + "/"):
    for objeto in pagina.get("Contents", []):
        existentes[objeto["Key"]] = objeto["Size"]

subidos = 0
omitidos = 0
for carpeta in CARPETAS:
    for fichero in sorted((ORIGEN / carpeta).rglob("*.parquet")):
        clave = f"{PREFIJO}/{fichero.relative_to(ORIGEN).as_posix()}"
        if clave in existentes:
            omitidos += 1
            continue
        s3.upload_file(str(fichero), BUCKET, clave)
        print("Subido", clave)
        subidos += 1

clave_registro = f"{PREFIJO}/_registro/ejecuciones.csv"
if REGISTRO.exists() and REGISTRO.stat().st_size > existentes.get(clave_registro, 0):
    s3.upload_file(str(REGISTRO), BUCKET, clave_registro)
    print("Actualizado", clave_registro)

print(f"Ficheros nuevos: {subidos}. Ya estaban en raw: {omitidos}")

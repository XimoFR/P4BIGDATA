"""Mide los huecos de la recogida: capturas correctas frente a esperadas, por fuente y día.

Lee raw/urbano/_registro/ejecuciones.csv del Data Lake. Cuenta todos los días desde la
primera captura hasta ayer, también los que no tienen ninguna.
"""
import io
import os
from datetime import datetime, timedelta, timezone

import boto3
import pandas as pd
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

# Capturas al día que pide el enunciado
ESPERADAS = {"espiras": 24, "tramos": 24, "aire": 24, "meteo": 24, "estado": 96, "aemet": 4}

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)
objeto = s3.get_object(Bucket="datalake", Key="raw/urbano/_registro/ejecuciones.csv")
registro = pd.read_csv(io.BytesIO(objeto["Body"].read()))
registro["dia"] = registro["captura_utc"].str[:10]

correctas = registro[registro["ok"] == 1].groupby(["dia", "fuente"]).size()

ayer = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
dias = pd.date_range(registro["dia"].min(), ayer).strftime("%Y-%m-%d")

filas = []
for dia in dias:
    for fuente, esperadas in ESPERADAS.items():
        n = int(correctas.get((dia, fuente), 0))
        filas.append({"dia": dia, "fuente": fuente, "correctas": n, "esperadas": esperadas,
                      "huecos": max(esperadas - n, 0)})
tabla = pd.DataFrame(filas)

print("Capturas correctas por día (cabecera: fuente / esperadas al día)")
resumen = tabla.pivot(index="dia", columns="fuente", values="correctas")[list(ESPERADAS)]
resumen.columns = [f"{f}/{n}" for f, n in ESPERADAS.items()]
print(resumen.to_string())

print("\nTotal por fuente")
total = tabla.groupby("fuente")[["correctas", "esperadas", "huecos"]].sum()
total["% recogido"] = (100 * total["correctas"] / total["esperadas"]).round(1)
print(total.to_string())

incompletos = tabla[tabla["huecos"] > 0]["dia"].nunique()
print(f"\nDías incompletos: {incompletos} de {len(dias)}")

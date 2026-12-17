"""Lanza el ETL contra el MinIO local, tomando la contraseña del .env de la raíz.

Solo pone las variables de entorno que pide el enunciado y ejecuta el script.
"""
import os
import runpy
import sys
from pathlib import Path

from dotenv import load_dotenv

aqui = Path(__file__).resolve().parent
load_dotenv(aqui.parent / ".env")
os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "admin")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", os.environ["MINIO_PASSWORD"])
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
runpy.run_path(str(aqui / "etl_urbano_pandas_s3.py"), run_name="__main__")

#!/usr/bin/env bash
# Trae las capturas nuevas del servidor del recolector y las sube a la zona raw.
# Uso, desde la raíz del proyecto:  bash datalake/actualizar_raw.sh
#
# En .env:  SERVIDOR_RECOLECTOR=usuario@servidor:/opt/p4urbano/data/raw/
# Si está vacío, el recolector se ejecuta en este equipo y no hace falta rsync.
set -e
cd "$(dirname "$0")/.."

SERVIDOR_RECOLECTOR=$(grep '^SERVIDOR_RECOLECTOR=' .env | cut -d= -f2- | tr -d '\r' || true)

if [ -n "$SERVIDOR_RECOLECTOR" ]; then
    echo "Sincronizando desde $SERVIDOR_RECOLECTOR"
    rsync -av "$SERVIDOR_RECOLECTOR" data/raw/   # sin --delete: nunca se borra nada
else
    echo "SERVIDOR_RECOLECTOR vacío: se usan las capturas locales de data/raw"
fi

if [ -x .venv/Scripts/python.exe ]; then
    .venv/Scripts/python.exe datalake/subir_raw.py   # Windows (Git Bash)
else
    .venv/bin/python datalake/subir_raw.py           # Linux
fi

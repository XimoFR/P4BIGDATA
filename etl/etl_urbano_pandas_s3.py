import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

# --- Configuración (paso 2 del enunciado) ---
BUCKET = os.getenv("S3_BUCKET", "datalake")
# Con pyarrow.fs las rutas van sin el prefijo "s3://": bucket/clave
DATALAKE_TRUSTED = f"{BUCKET}/trusted/urbano"
DATALAKE_REFINED = f"{BUCKET}/refined/urbano"

ZONA = os.getenv("ZONA_HORARIA", "UTC")
# Una lectura de espira más antigua que esto respecto a su captura se descarta
HORAS_MAX_LECTURA = 2
# Nombres del Geoportal -> nombres que usa el ETL
COLUMNAS_ESPIRAS = {"idpm": "punto_medida", "ih": "intensidad",
                    "fecha_actualizacion": "timestamp"}

ENDPOINT = os.getenv("S3_ENDPOINT_URL")
# Las credenciales NO se escriben en el código: pyarrow las toma del entorno
S3 = fs.S3FileSystem(endpoint_override=ENDPOINT) if ENDPOINT else fs.S3FileSystem()


# --- Funciones auxiliares (paso 3 del enunciado) ---
def a_numero(serie: pd.Series) -> pd.Series:
    """Convierte a número; lo que no se puede convertir queda como nulo."""
    return pd.to_numeric(serie, errors="coerce")


def a_fecha_utc(serie: pd.Series) -> pd.Series:
    """Epoch en milisegundos (como lo da ArcGIS) o texto -> fecha UTC.

    Si un epoch en milisegundos se convirtiera sin indicar la unidad, pandas
    lo leería como nanosegundos y saldrían fechas de 1970.
    Lo que no se pueda interpretar queda como nulo (NaT).
    """
    if pd.api.types.is_numeric_dtype(serie):
        return pd.to_datetime(serie, unit="ms", utc=True, errors="coerce")
    return pd.to_datetime(serie, utc=True, errors="coerce")


def anadir_fecha_hora(df: pd.DataFrame) -> pd.DataFrame:
    """Crea las columnas 'fecha' y 'hora' a partir de 'timestamp'."""
    ts = a_fecha_utc(df["timestamp"]).dt.tz_convert(ZONA)
    return df.assign(fecha=ts.dt.date, hora=ts.dt.hour)


# --- Extracción ---
def leer(ruta: str) -> pd.DataFrame:
    """Lee todos los Parquet que cuelgan de 'ruta' y los une en un DataFrame.

    Se lee fichero a fichero y se une con pandas porque el tipo de una columna
    puede cambiar entre capturas (por ejemplo, si en una viene entera a nulo).
    """
    selector = fs.FileSelector(ruta, recursive=True)
    ficheros = sorted(
        f.path for f in S3.get_file_info(selector)
        if f.is_file and f.path.endswith(".parquet")
    )
    if not ficheros:
        raise FileNotFoundError(f"No hay ficheros Parquet en {ruta}")

    partes = []
    for fichero in ficheros:
        with S3.open_input_file(fichero) as f:
            partes.append(pq.ParquetFile(f).read().to_pandas())
    return pd.concat(partes, ignore_index=True)


# --- Transformación ---
def limpiar_espiras(df: pd.DataFrame) -> pd.DataFrame:
    """Deja una fila por punto de medida y lectura válida.

    Imprime cuántas filas se descartan en cada paso (esas cifras van al README).
    """
    def paso(texto: str, antes: int, despues: pd.DataFrame) -> pd.DataFrame:
        print(f"  {texto:<38} -{antes - len(despues):>5}   quedan {len(despues):>5}")
        return despues

    print("\n=== Limpieza de espiras ===")
    print(f"  {'filas de entrada':<38}          {len(df):>5}")

    # 1. Nombres del Geoportal -> nombres del ETL (si ya vienen renombradas, no hace nada)
    df = df.rename(columns=COLUMNAS_ESPIRAS)
    df = df[["punto_medida", "intensidad", "timestamp", "captura_utc"]].copy()

    # 2. Tipos: fechas a UTC e intensidad a número (lo ilegible queda nulo)
    df["timestamp"] = a_fecha_utc(df["timestamp"])
    df["captura_utc"] = a_fecha_utc(df["captura_utc"])
    df["intensidad"] = a_numero(df["intensidad"])

    # 3. Nulos, fechas ilegibles y el centinela -1
    n = len(df)
    df = paso("punto o intensidad nulos", n, df.dropna(subset=["punto_medida", "intensidad"]))
    n = len(df)
    df = paso("fechas nulas o ilegibles", n, df.dropna(subset=["timestamp", "captura_utc"]))
    n = len(df)
    df = paso("centinela -1", n, df[df["intensidad"] != -1])

    # 4. Lecturas caducadas: más de HORAS_MAX_LECTURA entre la lectura y su captura
    n = len(df)
    antiguedad = df["captura_utc"] - df["timestamp"]
    df = paso(f"lecturas de más de {HORAS_MAX_LECTURA} h", n,
              df[antiguedad <= pd.Timedelta(hours=HORAS_MAX_LECTURA)])

    # 5. Duplicados entre capturas: por la marca de la fuente, no por la de captura
    n = len(df)
    df = paso("duplicados entre capturas", n,
              df.sort_values("captura_utc", kind="stable")
                .drop_duplicates(subset=["punto_medida", "timestamp"], keep="first"))

    # 6. El dato se publica después de la hora que mide: se resta una hora.
    #    Va al final, para no falsear la antigüedad del paso 4.
    df["timestamp"] = df["timestamp"] - pd.Timedelta(hours=1)

    return df.sort_values(["timestamp", "punto_medida"]).reset_index(drop=True)


def limpiar_calidad_aire(df: pd.DataFrame) -> pd.DataFrame:
    """Deja una fila por estación y hora de medición, con no2 y pm10 numéricos.

    Los nulos de no2 y pm10 se conservan: las medias los ignoran.
    """
    print("\n=== Limpieza de calidad del aire ===")
    print(f"  {'filas de entrada':<38}          {len(df):>5}")

    df = df[["estacion", "timestamp", "no2", "pm10", "captura_utc"]].copy()
    df["timestamp"] = a_fecha_utc(df["timestamp"])
    df["no2"] = a_numero(df["no2"])
    df["pm10"] = a_numero(df["pm10"])

    # Sin fecha no se puede agrupar por hora ni cruzar
    n = len(df)
    df = df.dropna(subset=["timestamp"])
    print(f"  {'fechas nulas o ilegibles':<38} -{n - len(df):>5}   quedan {len(df):>5}")

    n = len(df)
    df = (df.sort_values("captura_utc", kind="stable")
            .drop_duplicates(subset=["estacion", "timestamp"], keep="last"))
    print(f"  {'duplicados (estacion + timestamp)':<38} -{n - len(df):>5}   quedan {len(df):>5}")

    return df.sort_values(["timestamp", "estacion"]).reset_index(drop=True)


def preparar_meteo(df: pd.DataFrame) -> pd.DataFrame:
    """Deja una sola fila por fecha.

    AEMET es una predicción a 7 días, así que el mismo día aparece en varias
    capturas. Nos quedamos con la más reciente; si no, el join duplicaría filas.
    """
    print("\n=== Preparación de meteo ===")
    print(f"  {'filas de entrada':<38}          {len(df):>5}")

    columnas = ["temperatura_maxima", "temperatura_minima", "probabilidad_precipitacion"]
    df = df[["fecha", *columnas, "captura_utc"]].copy()
    # Mismo tipo que la 'fecha' que crea anadir_fecha_hora (datetime.date).
    # Ya es un día de calendario: no se le aplica zona horaria.
    df["fecha"] = pd.to_datetime(df["fecha"], errors="coerce").dt.date
    for c in columnas:
        df[c] = a_numero(df[c])

    n = len(df)
    df = df.dropna(subset=["fecha"])
    print(f"  {'fechas nulas o ilegibles':<38} -{n - len(df):>5}   quedan {len(df):>5}")

    n = len(df)
    df = (df.sort_values("captura_utc", kind="stable")
            .drop_duplicates(subset=["fecha"], keep="last"))
    print(f"  {'predicciones antiguas del mismo día':<38} -{n - len(df):>5}   quedan {len(df):>5}")

    return df.drop(columns="captura_utc").sort_values("fecha").reset_index(drop=True)


def trafico_por_hora(df: pd.DataFrame) -> pd.DataFrame:
    """Una fila por fecha y hora, con la intensidad media y máxima de la ciudad."""
    return (anadir_fecha_hora(df)
            .groupby(["fecha", "hora"], as_index=False)
            .agg(intensidad_media=("intensidad", "mean"),
                 intensidad_max=("intensidad", "max")))


def calidad_aire_por_hora(df: pd.DataFrame) -> pd.DataFrame:
    """Una fila por fecha y hora, con la media de NO2 y PM10 de todas las estaciones."""
    return (anadir_fecha_hora(df)
            .groupby(["fecha", "hora"], as_index=False)
            .agg(no2_medio=("no2", "mean"),
                 pm10_medio=("pm10", "mean")))


def combinar(trafico: pd.DataFrame, aire: pd.DataFrame, meteo: pd.DataFrame) -> pd.DataFrame:
    """Parte del tráfico y le pega el aire (por fecha y hora) y la meteo (por fecha).

    Con left join, una hora sin aire o sin meteo se mantiene con nulos, y una hora
    con aire pero sin tráfico se pierde. 'validate' hace fallar el script si hubiera
    claves repetidas a la derecha, que es lo que multiplicaría las filas.
    """
    return (trafico
            .merge(aire, on=["fecha", "hora"], how="left", validate="one_to_one")
            .merge(meteo, on="fecha", how="left", validate="many_to_one")
            .sort_values(["fecha", "hora"])
            .reset_index(drop=True))


# --- Indicadores ---
def indicador_trafico_calidad(df: pd.DataFrame) -> pd.DataFrame:
    """Indicador 1: ¿hay más contaminación cuando hay más tráfico?

    Clasifica cada hora por su intensidad media (Alto >= 800, Medio >= 400, Bajo)
    y calcula el NO2 y el PM10 medios de cada nivel y cuántas horas tiene.
    """
    nivel = np.select(
        [df["intensidad_media"] >= 800, df["intensidad_media"] >= 400],
        ["Alto", "Medio"],
        default="Bajo",
    )
    res = (df.assign(nivel_trafico=nivel)
             .groupby("nivel_trafico", as_index=False)
             .agg(no2_medio=("no2_medio", "mean"),
                  pm10_medio=("pm10_medio", "mean"),
                  horas=("hora", "size")))
    orden = {"Bajo": 0, "Medio": 1, "Alto": 2}
    return (res.sort_values("nivel_trafico", key=lambda s: s.map(orden))
               .reset_index(drop=True))


def resumen_diario(df: pd.DataFrame) -> pd.DataFrame:
    """Indicador 2: una fila por día, pensada para un dashboard.

    Tráfico, NO2 y PM10 son la media de las horas del día. La meteo es la misma
    en todas las horas del día, así que basta con 'first'.
    """
    return (df.groupby("fecha", as_index=False)
              .agg(intensidad_media=("intensidad_media", "mean"),
                   no2_medio=("no2_medio", "mean"),
                   pm10_medio=("pm10_medio", "mean"),
                   temperatura_maxima=("temperatura_maxima", "first"),
                   temperatura_minima=("temperatura_minima", "first"),
                   probabilidad_precipitacion=("probabilidad_precipitacion", "first"))
              .sort_values("fecha")
              .reset_index(drop=True))


# --- Carga ---
def guardar(df: pd.DataFrame, ruta: str, particion: str | None = None) -> None:
    """Escribe 'df' en Parquet en 'ruta', sustituyendo lo que hubiera antes.

    Es idempotente: escribe siempre con los mismos nombres (sobrescribe) y después
    borra los ficheros de ejecuciones anteriores que ya no correspondan, así que
    ejecutar el ETL dos veces deja exactamente lo mismo.
    Con 'particion' se crea una subcarpeta columna=valor por cada valor.
    """
    selector = fs.FileSelector(ruta, recursive=True, allow_not_found=True)
    anteriores = {f.path for f in S3.get_file_info(selector)
                  if f.is_file and f.path.endswith(".parquet")}

    if particion is None:
        partes = [(ruta, df)]
    else:
        partes = [(f"{ruta}/{particion}={valor}", grupo.drop(columns=particion))
                  for valor, grupo in df.groupby(particion)]

    escritos = set()
    for carpeta, parte in partes:
        fichero = f"{carpeta}/part-00000.parquet"
        escritos.add(fichero)
        tabla = pa.Table.from_pandas(parte, preserve_index=False)
        pq.write_table(tabla, fichero, filesystem=S3)
        print(f"  {len(parte):>3} filas  ->  {fichero}")

    # Se borra lo que sobra al final: si algo falla antes, lo anterior sigue ahí
    for sobrante in sorted(anteriores - escritos):
        S3.delete_file(sobrante)
        print(f"  borrado (ya no corresponde): {sobrante}")


def main() -> None:
    # --- Extracción ---
    df_trafico = leer(f"{DATALAKE_TRUSTED}/trafico/espiras")
    df_aire = leer(f"{DATALAKE_TRUSTED}/calidad_aire")
    df_meteo = leer(f"{DATALAKE_TRUSTED}/meteo")

    # --- Transformación ---
    df_trafico_hora = trafico_por_hora(limpiar_espiras(df_trafico))
    df_aire_hora = calidad_aire_por_hora(limpiar_calidad_aire(df_aire))
    df_combinado = combinar(df_trafico_hora, df_aire_hora, preparar_meteo(df_meteo))

    df_indicador = indicador_trafico_calidad(df_combinado)
    df_resumen = resumen_diario(df_combinado)

    print("\n=== Indicador: tráfico vs calidad del aire ===")
    print(df_indicador.round(2).to_string(index=False))
    print("\n=== Resumen diario combinado ===")
    print(df_resumen.head(20).round(2).to_string(index=False))

    # --- Carga ---
    print("\n=== Carga en refined ===")
    guardar(df_indicador, f"{DATALAKE_REFINED}/trafico_vs_calidad_aire")
    guardar(df_resumen, f"{DATALAKE_REFINED}/resumen_diario", particion="fecha")


if __name__ == "__main__":
    main()

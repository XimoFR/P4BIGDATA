# Proyecto 4: BIGDATA

## Descripción y objetivo

Este proyecto tiene como objetivo preparar una estructura de trabajo para organizar la ingesta, el almacenamiento y el procesamiento de datos dentro del módulo de Big Data. El resultado será un flujo de trabajo documentado que permita preparar los datos para su análisis y visualización.

Caso de uso: Big Data urbano de Valencia (tráfico, calidad del aire y meteorología) con datos abiertos.

## Arquitectura

```mermaid
graph LR
    A[Fuentes de datos] --> B[Ingesta]
    B --> C[Almacenamiento]
    C --> D[Procesamiento]
    D --> E[Análisis y visualización]
```

## Estructura del repositorio

```text
P4BIGDATA/
├── .gitignore
├── README.md
├── requirements.txt
├── docker-compose.yml        # NiFi (ampliación)
├── .env.example              # MINIO_PASSWORD y SERVIDOR_RECOLECTOR (el .env real no se versiona)
├── datalake/                 # Bloque 3: subir_raw.py, actualizar_raw.sh, medir_huecos.py
├── recolector/               # independiente: se copia tal cual al servidor
│   ├── recolector.py
│   ├── crontab.txt           # programación en Linux
│   ├── programar_windows.ps1 # equivalente para probar en Windows
│   └── .env.example          # plantilla (el .env real no se versiona)
├── ingesta/
│   └── historico_aire.py     # carga única del histórico 2016-2022
├── nifi/                     # exportación del flujo NiFi (ampliación)
├── data/raw/                 # no versionado
├── logs/                     # no versionado
├── etl/
└── dashboard/
```

## Tecnologías

- Python 3.10 o superior (el recolector solo exige ≥ 3.9) con `requests`, `pyarrow` y `python-dotenv`.
- Git y GitHub.
- cron (Linux) / Programador de tareas (Windows) para la ingesta programada.
- Apache NiFi 1.28.1 (ampliación opcional).

Instalación:

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp recolector/.env.example recolector/.env           # y poner la AEMET_API_KEY
```

---

## Bitácora de prácticas

### Bloque 1: Ingesta batch

#### Fuentes de datos

| Fuente | Origen | Capa / endpoint | Clave | Frecuencia en origen | Histórico |
|---|---|---|---|---|---|
| Tráfico: espiras | Geoportal Valencia (ArcGIS MapServer) | `Trafico/MapServer/208` | No | Cada hora | No |
| Tráfico: tramos | Geoportal Valencia | `Trafico/MapServer/188` | No | Tiempo real | No |
| Tráfico: estado | Geoportal Valencia | `Trafico/MapServer/192` | No | Cada 3 min | No |
| Calidad del aire (estaciones) | Geoportal Valencia | `MedioAmbiente/MapServer/156` | No | Horaria | No (solo foto actual) |
| Meteorología municipal | Geoportal Valencia | `MedioAmbiente/MapServer/157` | No | Horaria | No |
| Meteorología (predicción) | AEMET OpenData | `prediccion/especifica/municipio/diaria/46250` | **Sí** (`AEMET_API_KEY`) | Diaria | No |
| Calidad del aire horaria 2016-2022 | CKAN `opendata.vlci.valencia.es` | `datastore_search` (2 recursos) | No | Carga única | Sí, hasta 2022 |

Consulta de ejemplo (base `https://geoportal.valencia.es/server/rest/services/OPENDATA`):

```text
<base>/Trafico/MapServer/208/query?where=1=1&outFields=*&f=json
<base>/Trafico/MapServer/208?f=pjson            # campos y tipos de la capa
&resultRecordCount=3                              # solo 3 registros
```

**Ninguna fuente pública ofrece histórico de tráfico** (ni de calidad del aire horaria desde 2023): el Geoportal solo da la foto del momento. El histórico se construye acumulando las capturas del recolector, y cada captura perdida es un hueco definitivo.

**Campos usados**

- *Espiras (208, 1211 registros)*: `idpm` (punto de medida), `ih` (vehículos/hora; `-1` = sin dato, `null` = sin lectura), `fecha_actualizacion` (epoch ms), `angulo`, más `longitud`/`latitud` añadidas desde la geometría.
- *Tramos (188)*: `idtramo`, `des_tramo`, `lectura`, `estado`, `imv`, `tipo_vehiculo`. *Estado (192)*: `idtramo`, `denominacion`, `estado`. Son capas de líneas: no llevan coordenadas.
- *Aire (156, 11 estaciones)*: `nombre`, `no2`, `pm10`, `pm25`, `so2`, `o3`, `co`, `fecha_carg` (epoch ms), `calidad_am`, `tipozona`, `tipoemisio`, `parametros`.
- *Meteo municipal (157, 5 estaciones)*: `nombre`, `fecha_carg`, `viento_dir`, `viento_vel`, `temperatur`, `humedad_re`, `presion_ba`, `precipitac`.
- *AEMET*: una fila por día pronosticado (`fecha`, `temperatura_maxima`, `temperatura_minima`, `probabilidad_precipitacion` del periodo `00-24`).
- *Histórico CKAN*: 28 columnas (2016-2021, 449.026 filas) y 31 (2021-2022, 201.480 filas): `fecha`, `hora`, `estacion`, contaminantes (`pm1`, `pm2_5`, `pm10`, `no`, `no2`, `nox`, `o3`, `so2`, `co`…) y meteo por estación.

#### Diagrama de la ingesta

```mermaid
flowchart TB
    subgraph SRV["Servidor siempre encendido (cron)"]
        R[recolector.py]
        G["Geoportal: espiras, tramos,<br/>estado, aire, meteo"]
        A["AEMET<br/>(predicción municipio 46250)"]
        D[("datos/&lt;fuente&gt;/fecha=.../*.parquet")]
        L[("_registro/ejecuciones.csv")]
        R --> G
        R --> A
        R --> D
        R --> L
    end
    H["historico_aire.py<br/>carga única"]
    P[("data/raw en el proyecto")]
    D -- rsync --> P
    L -- rsync --> P
    CKAN[(CKAN)] --> H
    H --> P
```

El recolector (en el servidor) guarda cada captura en Parquet y anota el resultado en `_registro/ejecuciones.csv`; esas carpetas se sincronizan con `rsync` a `data/raw/` del proyecto. El histórico 2016-2022 se descarga una sola vez desde CKAN directamente a `data/raw/`.

Ejemplo de sincronización, desde el proyecto:

```bash
rsync -av usuario@servidor:/opt/p4urbano/data/raw/ data/raw/
```

#### Estructura de lo almacenado

```text
data/raw/
├── trafico/{espiras,tramos,estado}/fecha=AAAA-MM-DD/<fuente>_AAAAMMDDTHHMMSSZ.parquet
├── calidad_aire/estaciones/fecha=.../aire_....parquet
├── calidad_aire/historico/origen={2016_2021,2021_2022}/historico.parquet
├── meteo/{municipal,aemet}/fecha=.../...parquet
└── _registro/ejecuciones.csv        # captura_utc, fuente, ok, filas, error
```

Cada fichero lleva la columna `captura_utc` (momento de la captura). Un fallo en una fuente se anota en `ejecuciones.csv` con `ok=0` y el mensaje, y **no impide recoger las demás**: ese registro es la base para medir huecos en el Bloque 4.

#### Programación (cron)

Ver [recolector/crontab.txt](recolector/crontab.txt). Se instala con `crontab recolector/crontab.txt` en un servidor siempre encendido.

| Fuente | Cron | Justificación |
|---|---|---|
| estado | `*/5 * * * *` | Origen cada 3 min; cada 5 min da una buena resolución con ~288 ficheros/día de 18 KB (≈5 MB/día). |
| tramos | `*/15 * * * *` | Tiempo real en origen, pero la lectura por tramo no necesita más de 4 fotos/hora. |
| espiras | `5 * * * *` | El sensor se actualiza cada hora; capturar más seguido repetiría datos. Minuto 5 para dejar margen a la publicación. |
| aire, meteo | `10 * * * *` | Datos horarios, publicados poco después de la hora en punto. |
| aemet | `30 6 * * *` | Predicción diaria; una llamada al día evita errores 429 y la API solo cambia unas pocas veces al día. |

Volumen estimado: ≈10 MB/día en Parquet con esta programación.

Para probarlo en Windows se incluye [recolector/programar_windows.ps1](recolector/programar_windows.ps1), que crea las mismas tareas en el Programador de tareas (`-Quitar` las elimina). Registro de ejecuciones en `logs/cron_<fuente>.log` y en `data/raw/_registro/ejecuciones.csv`.

Evidencia: las cinco tareas `P4-*` en el Programador de tareas de Windows, con su última ejecución y resultado correcto, y las líneas resultantes en `ejecuciones.csv`.

![Programador de tareas](docs/evidencias/programador_tareas.png)

#### Carga única del histórico de aire (2016-2022)

```bash
python ingesta/historico_aire.py            # no repite si ya existe
python ingesta/historico_aire.py --forzar   # vuelve a descargar
```

Se descargan dos recursos de CKAN con `datastore_search`:

| Origen | Resource id | Filas | Columnas |
|---|---|---|---|
| `origen=2016_2021` | `4be7248b-9597-4017-89af-82a9b6e2382f` | 449.026 | 28 |
| `origen=2021_2022` | `19b5a1a7-5888-4d3e-b69b-3c1436d64e6e` | 201.480 | 31 |

Todos los valores se guardan como **texto, tal cual vienen**; solo se normalizan los nombres de columna (`PM2.5` → `pm2_5`). Se escribe a un fichero temporal que sustituye al final, así una descarga cortada no deja datos a medias.

#### Incidencias encontradas

- **Ejemplo de aire del enunciado**: era una copia del de tráfico. Los campos reales de la capa 156 son `nombre`, `no2`, `pm10`, `fecha_carg`, etc.
- **Formato de las peticiones**: se usa `f=json` con paginación (`exceededTransferLimit`) y `outSR=4326`; la longitud y la latitud se añaden desde `geometry` en las capas de puntos.
- **Espiras sin dato**: en la captura del 2026-11-04, 213 de 1211 registros tenían `ih` y `fecha_actualizacion` nulos y 39 tenían `ih = -1`. Hay 1211 registros pero 1210 `idpm` distintos (un punto duplicado).
- **Aire**: Boulevar Sur y Viveros devuelven `pm10` nulo (no lo miden). Las agregaciones deben ignorar nulos.
- **Capas de líneas**: `tramos` y `estado` no tienen `longitud`/`latitud`.
- **AEMET**: probabilidad de precipitación a `None` a partir del quinto día de la predicción (AEMET no la da). No se han observado errores 429 con una llamada diaria. Se usa el endpoint de predicción por municipio 46250; el enunciado menciona también la estación 8416, que no se ha usado.
- **Tres recursos de histórico en CKAN**: el recurso "2016-2020" tiene 352.666 filas y no coincide con el enunciado; se usan "desde 2016" (449.026) y "2021-2022" (201.480).
- **Columna `Id` y `_id`**: el recurso 2021-2022 trae `Id` y el `_id` interno de CKAN, que chocaban al normalizar los nombres; `_id` se renombra a `ckan_id`.
- **Descarga cortada**: el servidor CKAN truncó una respuesta (`IncompleteRead`); el reintento cubre ahora cualquier error de red o JSON incompleto.
- **Calidad del histórico (para el Bloque 4)**: fechas con día y mes intercambiados (p. ej. `fecha=2021-03-07` con `dia_del_mes=3`), `fecha` con formatos `2020-01-01T00:00:00` y `2022-10-05` según el recurso, y horas con formatos `0:00:00` y `4:00` mezclados.
- **Programador de tareas**: (1) por defecto Windows no lanza tareas con el portátil a batería y la tarea acababa con resultado 0 sin ejecutar nada; se corrigió con `-AllowStartIfOnBatteries` y `-StartWhenAvailable`. (2) Varias tareas lanzadas a la vez fallaban (resultado 1) al escribir en el mismo `cron.log`; ahora hay un log por fuente. (3) `schtasks /TR` admite 261 caracteres como máximo; se usa el lanzador corto `ejecutar.cmd`.
- **Windows**: `pyarrow` no cargaba por una directiva de Control de aplicaciones de Windows que bloquea DLL sin firmar; se resolvió desactivándola. En Windows hace falta además `tzdata` para leer zonas horarias.

### Ampliación: captura de espiras con Apache NiFi

Despliegue: `docker compose up -d nifi` y acceso a `https://localhost:8443/nifi` (usuario `admin`; la contraseña está en `docker-compose.yml`). La carpeta `data/raw/nifi` del host se monta en `/data/raw/nifi` del contenedor.

Flujo (cada hora): `InvokeHTTP` → `EvaluateJsonPath` → `SplitJson` → `UpdateAttribute` → `PutFile`. `PutFile` no tiene propiedad de nombre de fichero (usa el atributo `filename` del flowfile), por eso se añade `UpdateAttribute` para poner el nombre con marca de tiempo.

| Procesador | Configuración |
|---|---|
| InvokeHTTP | GET `https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208/query?where=1=1&outFields=*&f=geojson`, Run Schedule 1 hour |
| EvaluateJsonPath | Destination `flowfile-content`, propiedad `features` = `$.features` |
| SplitJson | JsonPath Expression `$` (un flowfile por punto de medida) |
| UpdateAttribute | Propiedad `filename` = `espiras_${now():format('yyyyMMdd-HHmmss')}_${fragment.index}.json` |
| PutFile | Directory `/data/raw/nifi` |

**Incidencia con el certificado del Geoportal**: la primera ejecución de `InvokeHTTP` falló con `SSLHandshakeException: PKIX path building failed`. El Geoportal usa certificados de la ACCV, cuya raíz no está en el almacén de confianza del Java del contenedor (`openssl` sí la reconoce). Solución: crear un truststore PKCS12 con la cadena ACCV (`keytool -importcert` dentro del contenedor, en `/opt/nifi/nifi-current/conf/p4-truststore.p12`) y asignar a `InvokeHTTP` un `StandardSSLContextService` que lo use, en lugar de desactivar la verificación TLS.

**Resultado**: con *Run Once* en `InvokeHTTP` el flujo produjo 1 flowfile (503 KB) que `SplitJson` dividió en **1.211** (uno por punto de medida) y `PutFile` escribió como 1.211 ficheros `espiras_AAAAMMDD-HHMMSS_<n>.json` en `data/raw/nifi/` (≈425 bytes cada uno), con todas las colas a 0. Flujo exportado con *Download flow definition* en [nifi/espiras_flow.json](nifi/espiras_flow.json) (sin contraseñas: el truststore es un valor sensible y NiFi no lo exporta).

![Flujo NiFi en ejecución](docs/evidencias/nifi_flujo.png)

![Data Provenance de un flowfile en PutFile](docs/evidencias/nifi_provenance.png)

#### Comparativa: recolector Python frente a flujo NiFi

Basada en lo observado al construir y ejecutar ambos. Nota: el primer procesador se creó desde la interfaz y el resto del flujo se configuró mediante la API REST de NiFi, así que el tiempo de desarrollo no es el de un montaje enteramente manual.

| Aspecto | Recolector Python | Flujo NiFi |
|---|---|---|
| Tiempo de desarrollo | Unas pocas funciones (≈150 líneas en `recolector.py`); el reintento, el Parquet y el registro CSV hay que escribirlos, pero `requests` resolvió el certificado del Geoportal sin configurar nada | Imagen de 3,3 GB, 1-2 min de arranque, 5 procesadores y 4 conexiones. Hubo que resolver el certificado ACCV (truststore + servicio SSL) y añadir `UpdateAttribute`, porque `PutFile` no tiene propiedad de nombre de fichero. No se guarda en Parquet ni se registra el resultado en un CSV |
| Facilidad para depurar un fallo | Traza en `logs/cron_<fuente>.log` y mensaje en `ejecuciones.csv`; se reproduce ejecutando el script a mano | El error aparece al instante como *bulletin* sobre el procesador (el `PKIX path building failed` se vio en la propia pantalla), pero la causa real exigió `docker logs`, `openssl` y `keytool` dentro del contenedor |
| Visibilidad del estado en ejecución | Ninguna salvo los logs; hay que consultar `ejecuciones.csv` o el Programador de tareas | Contadores In/Out, colas entre procesadores (1 → 1 → 1.211 → 1.211 → 1.211, todas a 0) y Data Provenance de cada flowfile, todo en tiempo real |
| Facilidad de versionado en Git | Texto plano, diffs legibles | Un JSON de ≈21 KB (`espiras_flow.json`) con identificadores, posiciones en el lienzo y descriptores de propiedades: versionable, pero con diffs ruidosos y poco legibles |
| Recursos necesarios en el servidor | Python + 3 librerías, sin servicios; basta con cron y se ejecuta unos segundos | Contenedor Java permanente: imagen de 3,3 GB y 1,63 GiB de RAM en reposo (≈6 % de CPU), y genera 1.211 ficheros pequeños en lugar de un Parquet de ≈90 KB |

### Bloque 3: Data Lake en MinIO

#### Despliegue (apartado 6)

El Data Lake ya está desplegado. MinIO está en el `docker-compose.yml` del Proyecto 1 (`P1ITACA_XML`: servicio `minio`, contenedor `bigdata-minio`, volumen `minio-data`) y lo comparten todos los proyectos. Un único bucket `datalake`, con este proyecto bajo el prefijo `urbano`. La contraseña está en `MINIO_PASSWORD` del `.env` de la raíz (no versionado; plantilla en `.env.example`).

```bash
cd ../P1ITACA_XML && docker compose up -d minio && cd ../P4BIGDATA
pip install -r requirements.txt          # añade boto3 y pandas
python datalake/verificar_conexion.py
```

Consola web de MinIO con el bucket `datalake` creado:

![Bucket datalake en la consola de MinIO](docs/evidencias/p6_consola_bucket.png)

#### Zona raw del Proyecto 4 (apartado 7)

```bash
bash datalake/actualizar_raw.sh          # rsync (si hay servidor) + subir_raw.py
python datalake/medir_huecos.py
docker exec bigdata-minio mc tree local/datalake/raw/urbano
```

- `datalake/subir_raw.py` sube `data/raw/{trafico,calidad_aire,meteo}` a `raw/urbano/` **con la misma estructura de carpetas del recolector**. Es incremental: lista lo que ya hay en MinIO y solo sube los ficheros nuevos, nunca sobrescribe ni borra. La segunda ejecución no sube nada (`Ficheros nuevos: 0`).
- La única excepción es `_registro/ejecuciones.csv`. El recolector solo le añade líneas al final, así que se vuelve a subir cuando el local es más grande que el de MinIO. Si no se hiciera, el registro se quedaría congelado en la primera subida.
- El histórico de aire 2016-2022 (`calidad_aire/historico/origen=.../`) se sube por el mismo camino la primera vez y después se ignora.
- `data/raw/nifi/` (la ampliación de NiFi del Bloque 1) **no se sube**. Son 1.211 JSON de prueba de una sola captura de espiras, que ya está en Parquet desde el recolector.
- `datalake/actualizar_raw.sh` hace el `rsync` desde el servidor del recolector (`SERVIDOR_RECOLECTOR` en `.env`) y después lanza `subir_raw.py`. En nuestro caso el recolector se ejecutaba en este mismo equipo (Programador de tareas), así que `SERVIDOR_RECOLECTOR` está vacío y el script se salta el `rsync`. En el Bloque 7 será la primera tarea del DAG de Airflow. Con `.gitattributes` el `.sh` se guarda con saltos de línea de Linux.

Árbol de zonas y particiones (`mc tree`):

![mc tree raw/urbano](docs/evidencias/p7_mc_tree.png)

**Clave de particionado: `fecha`.** Las capturas llegan cada hora y las consultas típicas son por día o por mes ("tráfico de esta semana"). Con `fecha=AAAA-MM-DD` Spark descarta los días que no necesita. Por hora sería demasiado fino: saldrían miles de carpetas con un fichero diminuto cada una. Por año sería demasiado ancho. El histórico de aire es una carga única que no crece, así que solo se separa por `origen` (los dos ficheros del portal). En el Proyecto 1 se particiona por `anyo` porque allí los datos llegan por curso académico.

La zona trusted de este proyecto no se genera aquí: raw ya es Parquet, y lo que falta es limpieza de verdad (fechas con día y mes cambiados, horas en formatos distintos, duplicados…), que hará Spark en el Bloque 4.

#### Huecos de la recogida

`datalake/medir_huecos.py` lee `raw/urbano/_registro/ejecuciones.csv` desde MinIO y cuenta, por fuente y día, las capturas correctas (`ok = 1`) frente a las esperadas que da el enunciado (24 al día para espiras, tramos, aire y meteo, 96 para estado y 4 para AEMET). Cuenta todos los días desde la primera captura (2026-11-03) hasta ayer, también los que no tienen ninguna.

| Día | espiras /24 | tramos /24 | aire /24 | meteo /24 | estado /96 | aemet /4 |
|---|---|---|---|---|---|---|
| 2026-11-03 | 1 | 1 | 1 | 1 | 1 | 0 |
| 2026-11-04 | 0 | 0 | 1 | 1 | 1 | 1 |
| 2026-11-05 a 2026-11-09 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-10 | 3 | 10 | 4 | 3 | 21 | 2 |
| 2026-11-11 a 2026-12-02 | 0 | 0 | 0 | 0 | 0 | 0 |

| Fuente | Correctas | Esperadas | % recogido |
|---|---|---|---|
| espiras | 4 | 720 | 0,6 % |
| tramos | 11 | 720 | 1,5 % |
| aire | 6 | 720 | 0,8 % |
| meteo | 5 | 720 | 0,7 % |
| estado | 23 | 2.880 | 0,8 % |
| aemet | 3 | 120 | 2,5 % |

**Los 30 días están incompletos.** El recolector solo se ejecutó en pruebas los días 3, 4 y 10 de noviembre, y las tareas del Programador de tareas ya no existen, así que desde el 11 de noviembre no se recoge nada. Como no hay histórico público de tráfico, **estos huecos no se pueden recuperar**, y el Bloque 4 tendrá que tratarlos (solo hay datos de tráfico de 2 días). Para seguir acumulando histórico hay que volver a programar el recolector (`recolector/programar_windows.ps1`) o, mejor, dejarlo en un servidor siempre encendido.

Nota: nuestro crontab no captura con la misma frecuencia que la del enunciado (estado cada 5 min = 288/día, tramos cada 15 min = 96/día, AEMET 1/día). La tabla usa las del enunciado; con las nuestras, AEMET nunca llegaría a 4 al día aunque funcione bien.

---

## Práctica 15: ETL urbano con Python y pandas sobre S3

ETL batch que lee tráfico, calidad del aire y meteorología de `trusted/urbano`, limpia cada fuente, las lleva a un grano común (la hora), las cruza y escribe dos indicadores en Parquet en `refined/urbano`.

Script: [etl/etl_urbano_pandas_s3.py](etl/etl_urbano_pandas_s3.py). Salida de una ejecución completa: [docs/evidencias/p15_salida_etl.txt](docs/evidencias/p15_salida_etl.txt).

### Arquitectura

```mermaid
flowchart TD
    subgraph T["S3 · zona trusted"]
        E["trafico/espiras/"]
        A["calidad_aire/"]
        M["meteo/"]
    end
    E --> LE["limpiar_espiras"] --> TH["trafico_por_hora"]
    A --> LA["limpiar_calidad_aire"] --> AH["calidad_aire_por_hora"]
    M --> PM["preparar_meteo"]
    TH --> C["combinar<br/>(left join)"]
    AH --> C
    PM --> C
    C --> I1["indicador_trafico_calidad"]
    C --> I2["resumen_diario"]
    subgraph R["S3 · zona refined"]
        O1["trafico_vs_calidad_aire/"]
        O2["resumen_diario/<br/>particionado por fecha"]
    end
    I1 --> O1
    I2 --> O2
```

### Origen de la zona trusted

[datalake/generar_trusted_urbano.py](datalake/generar_trusted_urbano.py) crea `trusted/urbano` a partir de `raw/urbano`, sin limpiar nada:

| raw/urbano | trusted/urbano | Observaciones |
|---|---|---|
| `trafico/espiras/` | `trafico/espiras/` | Única capa de tráfico que usa el ETL |
| `calidad_aire/estaciones/` | `calidad_aire/` | Se renombra `nombre` → `estacion` y `fecha_carg` → `timestamp`. El histórico 2016-2022 no se usa |
| `meteo/aemet/` | `meteo/` | Es la fuente con temperatura máxima, mínima y probabilidad de precipitación |

### Problemas de los datos y filas descartadas

| Fuente | Problema | Qué se hace | Filas descartadas |
|---|---|---|---:|
| Espiras (4.844 filas) | Intensidad nula | Descartar | 850 |
| | Fechas nulas o ilegibles | Descartar | 0 |
| | Centinela `ih = -1` | Descartar | 121 |
| | Lectura con más de 2 h respecto a su captura | Descartar | 4 |
| | Misma lectura en varias capturas | Deduplicar por `punto_medida` + `timestamp` | 0 |
| | La lectura se publica después de la hora que mide | Restar una hora (después del filtro de antigüedad) | — |
| | **Quedan** | | **3.869** |
| Calidad del aire (66 filas) | Misma lectura repetida | Deduplicar por `estacion` + `timestamp` | 0 |
| | `no2` y `pm10` pueden ser texto o nulos | Convertir a número; los nulos se conservan | — |
| | **Quedan** | | **66** |
| Meteo (21 filas) | AEMET predice 7 días: la misma fecha sale en varias capturas | Quedarse con la predicción más reciente | 8 |
| | **Quedan** | | **13** |

No hubo duplicados de espiras porque el Geoportal se actualizó entre capturas: incluso en las dos del 10 de noviembre hechas con 17 minutos de diferencia, el 92 % de los puntos tenía otra intensidad.

### Variables de entorno

| Variable | Uso | Valor en local |
|---|---|---|
| `S3_BUCKET` | Nombre del bucket (por defecto `datalake`) | `datalake` |
| `ZONA_HORARIA` | Zona para agrupar por fecha y hora (por defecto `UTC`) | `UTC` |
| `S3_ENDPOINT_URL` | Solo para MinIO u otro S3 compatible | `http://127.0.0.1:9000` |
| `AWS_ACCESS_KEY_ID` | Usuario | `admin` |
| `AWS_SECRET_ACCESS_KEY` | Contraseña | la de `MINIO_PASSWORD` en `.env` |

### Cómo se ejecuta

```bash
# 1. MinIO (compose del Proyecto 1)
cd ../P1ITACA_XML && docker compose up -d minio && cd ../P4BIGDATA

# 2. Dependencias
pip install -r requirements.txt

# 3. Crear trusted/urbano (solo hace falta si no existe o hay capturas nuevas)
python datalake/generar_trusted_urbano.py

# 4. ETL (ejecutar_local.py pone las variables de entorno leyendo el .env)
python etl/ejecutar_local.py

#    Lo mismo, midiendo tiempo y memoria
python etl/medir.py
```

En Windows, `ejecutar_etl.bat` hace el paso 4 con medición y deja la salida en `logs/etl.txt`.

### Resultados

Tráfico frente a calidad del aire:

| Nivel de tráfico | NO₂ medio | PM10 medio | Horas |
|---|---:|---:|---:|
| Medio (400 a 799) | 24,18 | 24,33 | 2 |
| Alto (800 o más) | 22,20 | 23,62 | 1 |

Resumen diario:

| Fecha | Intensidad media | NO₂ | PM10 | T. máx. | T. mín. | Prob. lluvia |
|---|---:|---:|---:|---:|---:|---:|
| 2026-11-03 | 655,27 | — | — | — | — | — |
| 2026-11-10 | 714,39 | 23,19 | 23,98 | 26 | 16 | 0 % |

### Idempotencia

`guardar()` escribe siempre con el mismo nombre de fichero (sobrescribe) y después borra los Parquet de ejecuciones anteriores que ya no correspondan. Comprobado con dos ejecuciones seguidas: misma salida, mismos ficheros y ninguna fila duplicada.

### Tiempo, memoria y estimación de volumen

Con los datos actuales, en un portátil con Windows y MinIO en Docker: **1,04 s** y **118 MB** de memoria máxima (RSS), medidos con `etl/medir.py`.

Para estimar hasta dónde llega, se replicaron las espiras a volumen de captura horaria completa (1.211 puntos × 24 h) y se midió la limpieza y la agregación en memoria (en Linux, sin contar la lectura desde S3):

| Datos de espiras | Filas | Memoria máxima |
|---|---:|---:|
| 1 mes | 872.000 | 336 MB |
| 3 meses | 2,6 millones | 850 MB |

El crecimiento es aproximadamente lineal, unos **260 MB por mes**. Extrapolando, con 4 GB de RAM libres este ETL aguantaría **alrededor de 15 meses** de datos, y con 8 GB unos 30. A partir de ahí habría que procesar por lotes (por ejemplo, mes a mes) o leer solo las columnas y fechas necesarias. Es una estimación: no incluye el coste de listar y leer miles de ficheros desde S3.

### Supuestos y limitaciones

- Fechas y horas se agrupan en UTC.
- El cruce parte del tráfico (`left join`): una hora sin aire o sin meteo se conserva con nulos, y una hora con aire pero sin tráfico se pierde.
- Los umbrales de 800 y 400 se aplican a la intensidad media de toda la ciudad. Con estos datos la media horaria va de 602 a 826, así que se han dejado los del enunciado.
- El 3 de noviembre no tiene meteo porque la primera captura de AEMET es del día 4, y su única hora de tráfico (10 h) no coincide con ninguna medición de aire.
- **La muestra es muy pequeña** (3 horas de tráfico en 2 días) y solo 2 horas tienen dato de aire. Los indicadores demuestran que el ETL funciona, pero no permiten sacar conclusiones sobre la relación entre tráfico y contaminación.

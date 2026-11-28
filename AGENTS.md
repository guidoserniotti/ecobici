# AGENTS.md - Contexto y Reglas del Proyecto Ecobici Pipeline

Este archivo proporciona el contexto técnico, arquitectónico y las reglas de negocio estrictas para que cualquier agente de IA (GitHub Copilot, Cursor, etc.) asista en el desarrollo de este proyecto de Ingeniería y Ciencia de Datos.

## 1. Descripción General del Proyecto
Construcción de un pipeline de datos local tipo *Lakehouse* en miniatura bajo la arquitectura **Medallion (Bronze, Silver, Gold)** utilizando **Python (`pandas` + `pyarrow`)** y almacenamiento en formato **Parquet**.

* **Fuente de datos:** Sistema de bicicletas públicas Ecobici (Ciudad de Buenos Aires).
* **Años procesados:** `2016`, `2019` y `2024`.
* **Entidades:** `recorridos` (viajes, archivos `.zip` en origen) y `usuarios` (archivos `.csv` en origen).
* **Principios fundamentales:**
  * **Inmutabilidad de origen:** Nunca modificar ni descomprimir manualmente los archivos en `data/raw/`.
  * **Idempotencia:** Ejecutar `python main.py` múltiples veces debe producir exactamente los mismos archivos y conteos, sobrescribiendo resultados previos sin duplicar registros.
  * **Separación de responsabilidades:** Cada capa tiene un propósito único y lee exclusivamente de la capa inmediatamente anterior.
  * **Modularidad:** Todo el código debe estar estructurado en funciones limpias y ejecutarse de principio a fin mediante `main.py` sin intervención manual.

---

## 2. Estructura de Directorios Obligatoria

```text
ecobici-pipeline/
├── data/
│   ├── raw/                  # Archivos descargados (ZIP y CSV) sin modificar (ignorado en Git)
│   ├── bronze/               # Tablas Parquet crudas particionadas por año (ignorado en Git)
│   ├── silver/               # Tablas Parquet limpias, unificadas y cuarentena (ignorado en Git)
│   └── gold/                 # Modelo estrella en Parquet (ignorado) + reportes CSV (versionado)
│       └── reportes/         # Únicos archivos de datos que se incluyen en la entrega final
├── src/
│   ├── __init__.py
│   ├── bronze.py             # Tarea 2: Ingesta cruda a Parquet
│   ├── silver.py             # Tarea 3: Limpieza, tipado, normalización y cuarentena
│   ├── gold.py               # Tarea 4: Construcción del Modelo Estrella
│   └── reportes.py           # Tarea 5: Generación de los 5 reportes CSV
├── main.py                   # Orquestador principal del pipeline completo
├── DECISIONES.md             # Documentación de exploración (Tarea 1) y supuestos técnicos
├── README.md                 # Instrucciones de instalación y ejecución
├── requirements.txt          # Dependencias (pandas, pyarrow)
└── AGENTS.md                 # Este archivo de contexto
```

---

## 3. Especificaciones Detalladas por Capa (Paso a Paso)

### Tarea 1: Exploración (`DECISIONES.md`)
* Antes de transformar datos, se deben perfilar los 6 archivos de `data/raw/` (usando `nrows=1000` y conteo total de líneas).
* Documentar en `DECISIONES.md`: nombre interno dentro del ZIP, delimitador (`,` o `;`), encoding (`utf-8` o `latin-1`), nombres originales de columnas, formato de fechas, existencia/unidad de duración, existencia de `id_usuario` y total de filas por año.

### Tarea 2: Capa Bronze (`src/bronze.py`)
* **Objetivo:** Copia fiel de los datos originales en formato Parquet.
* **Reglas:**
  * Leer los recorridos directamente desde el `.zip` usando `zipfile` (para seleccionar el `.csv` correcto si hay múltiples archivos o carpetas ocultas como `__MACOSX`) y `pd.read_csv(..., dtype=str)`.
  * **TODO** debe leerse y guardarse como texto (`dtype=str`). Prohibido limpiar, renombrar o filtrar filas aquí.
  * Agregar 3 columnas de metadatos:
    * `_archivo_origen` (string): nombre del archivo en `data/raw/`.
    * `_fecha_ingesta` (string): timestamp ISO 8601 (`datetime.now().isoformat(timespec="seconds")`).
    * `_anio` (string): `"2016"`, `"2019"` o `"2024"`.
* **Rutas de salida:**
  * `data/bronze/recorridos/anio={2016|2019|2024}/data.parquet`
  * `data/bronze/usuarios/anio={2016|2019|2024}/data.parquet`

### Tarea 3: Capa Silver (`src/silver.py`)
* **Objetivo:** Unificar los tres años en un esquema canónico único, tipado, normalizado y validado.
* **Esquema Canónico `silver/viajes.parquet`:**
  * `id_viaje`: `string`
  * `fecha_hora_inicio`: `datetime64[ns]`
  * `fecha_hora_fin`: `datetime64[ns]`
  * `duracion_seg`: `Int64` (si falta o está en otra unidad, calcular como `(fecha_hora_fin - fecha_hora_inicio).dt.total_seconds()`)
  * `id_estacion_origen`: `Int64`
  * `nombre_estacion_origen`: `string` (sin espacios extremos, en MAYÚSCULAS, sin espacios dobles)
  * `id_estacion_destino`: `Int64`
  * `nombre_estacion_destino`: `string` (normalizado igual que origen)
  * `id_usuario`: `string` (puede ser nulo)
  * `anio_fuente`: `Int64`
* **Esquema Canónico `silver/usuarios.parquet`:**
  * `id_usuario`: `string` (no nulo)
  * `genero`: `string` (valores permitidos: `"F"`, `"M"`, `"OTRO"`, `"DESCONOCIDO"`)
  * `edad`: `Int64` (valores `< 16` o `> 90` se reemplazan por `pd.NA`, no se rechazan)
  * `fecha_alta`: `datetime64[ns]`
  * `anio_fuente`: `Int64`
* **Reglas de Calidad y Cuarentena (`silver/viajes_cuarentena.parquet`):**
  * Evaluar en orden estricto; si un registro falla múltiples reglas, asignar **únicamente el primer motivo**:
    1. `FECHA_INVALIDA`: `fecha_hora_inicio` o `fecha_hora_fin` es `NaT`.
    2. `ESTACION_NULA`: `id_estacion_origen` o `id_estacion_destino` es nulo (`pd.NA`).
    3. `FIN_ANTERIOR_A_INICIO`: `fecha_hora_fin < fecha_hora_inicio`.
    4. `DURACION_MAYOR_24H`: `duracion_seg > 86400` (o duración negativa si aplica).
    5. `DUPLICADO`: `id_viaje` ya apareció previamente.
  * **Usuarios:** Eliminar registros con `id_usuario` nulo. Si hay `id_usuario` duplicados, conservar el registro con `fecha_alta` más reciente.
* **Validaciones obligatorias antes de guardar:**
  * Conciliación estricta por año: `len(bronze) == len(silver) + len(cuarentena)`.
  * Validar tipos exactos mediante una función `validar_esquema(df, esquema_esperado)`.

### Tarea 4: Capa Gold (`src/gold.py`)
* **Objetivo:** Construir un Modelo Estrella usando claves naturales.
* **Tablas a generar en `data/gold/`:**
  1. `dim_fecha.parquet`: Rango continuo desde la fecha mínima a la máxima de los viajes.
     * Columnas: `fecha_key` (int `AAAAMMDD`), `fecha` (date/datetime), `anio` (int), `mes` (int), `dia` (int), `dia_semana` (string en español: `"lunes"`, `"martes"`, etc.), `es_fin_de_semana` (bool).
  2. `dim_estacion.parquet`: Consolidación de estaciones origen y destino. Si cambia de nombre entre años, conservar el del año más reciente.
     * Columnas: `id_estacion` (`Int64`), `nombre_estacion` (`string`), `primer_anio` (`Int64`), `ultimo_anio` (`Int64`).
  3. `dim_usuario.parquet`: A partir de `silver/usuarios`.
     * Columnas: `id_usuario` (`string`), `genero` (`string`), `edad` (`Int64`), `rango_etario` (`string`: `"16-25"`, `"26-35"`, `"36-50"`, `"51+"` o `"DESCONOCIDO"` si edad es nula), `anio_alta` (`Int64`).
  4. `fact_viajes.parquet`: Misma cantidad de filas que `silver/viajes`.
     * Columnas: `id_viaje` (`string`), `fecha_key` (int `AAAAMMDD` de inicio), `hora_inicio` (int `0-23`), `id_estacion_origen` (`Int64`), `id_estacion_destino` (`Int64`), `id_usuario` (`string`), `duracion_min` (float redondeado a 1 decimal), `es_circular` (bool: `id_estacion_origen == id_estacion_destino`).

### Tarea 5: Reportes (`src/reportes.py`)
* Generar 5 archivos CSV en `data/gold/reportes/` leyendo exclusivamente desde **Gold** (excepto el reporte 5):
  1. `viajes_por_mes.csv`: `anio`, `mes`, `cantidad_viajes`
  2. `top10_estaciones_por_anio.csv`: `anio`, `ranking` (1 a 10 por viajes iniciados), `nombre_estacion`, `cantidad_viajes`
  3. `duracion_por_rango_y_genero.csv`: `rango_etario`, `genero`, `cantidad_viajes`, `duracion_promedio_min`
  4. `viajes_circulares.csv`: `anio`, `total_viajes`, `viajes_circulares`, `porcentaje_circulares`
  5. `calidad_por_anio.csv`: `anio`, `filas_bronze`, `filas_silver`, `filas_cuarentena`, `porcentaje_cuarentena`

---

## 4. Convenciones de Código para el Agente
* **Tipos de Pandas:** Usar siempre tipos anulables modernos (`"Int64"`, `"string"`, `"boolean"`) en lugar de `int64` u `object` para evitar errores con valores nulos y asegurar compatibilidad con Parquet.
* **Rendimiento:** Evitar iteraciones fila por fila (`iterrows()`, `apply(..., axis=1)`). Utilizar operaciones vectorizadas de `pandas` y `numpy`. Si la memoria RAM es limitada, soportar lectura/escritura por bloques (`chunksize`).
* **Idioma:** Nombres de variables, funciones, docstrings y logs en **español**, siguiendo exactamente los nombres de columnas definidos en el esquema canónico.
* **Trazabilidad:** Imprimir logs claros en consola al iniciar y finalizar cada etapa, mostrando conteos de filas procesadas y tiempos de ejecución.
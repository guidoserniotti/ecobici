# Decisiones del proyecto

## Perfilado de archivos de origen

Los seis archivos se leen directamente, sin modificar los originales. Se detectó separador coma y codificación UTF-8 con BOM (`utf-8-sig`). Los recorridos se leen desde el miembro CSV de cada ZIP:

| Año  | Archivo dentro del ZIP                          | Columnas originales de recorridos                                                                                                                                                                                                                                                                                                                                                                                              | Fechas              | Duración de origen                                  | `id_usuario` |
| ---- | ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------- | --------------------------------------------------- | ------------ |
| 2016 | `recorridos-realizados-2016.csv`                | `periodo`, `genero_usuario`, `fecha_origen_recorrido`, `id_estacion_origen`, `nombre_estacion_origen`, `long_estacion_origen`, `lat_estacion_origen`, `domicilio_estacion_origen`, `duracion_recorrido`, `fecha_destino_recorrido`, `id_estacion_destino`, `nombre_estacion_destino`, `long_estacion_destino`, `lat_estacion_destino`, `domicilio_estacion_destino`                                                            | `%Y-%m-%d %H:%M:%S` | Texto tipo `0 days 00:16:29.000000000`              | No           |
| 2019 | `trips_2019.csv`                                | Columna inicial sin nombre, `Id_recorrido`, `duracion_recorrido`, `fecha_origen_recorrido`, `id_estacion_origen`, `nombre_estacion_origen`, `direccion_estacion_origen`, `long_estacion_origen`, `lat_estacion_origen`, `fecha_destino_recorrido`, `id_estacion_destino`, `nombre_estacion_destino`, `direccion_estacion_destino`, `long_estacion_destino`, `lat_estacion_destino`, `id_usuario`, `modelo_bicicleta`, `g�nero` | `%Y-%m-%d %H:%M:%S` | Segundos como texto, a veces con separador de miles | Sí           |
| 2024 | `badata_ecobici_recorridos_realizados_2024.csv` | `id_recorrido`, `duracion_recorrido`, `fecha_origen_recorrido`, `id_estacion_origen`, `nombre_estacion_origen`, `direccion_estacion_origen`, `long_estacion_origen`, `lat_estacion_origen`, `fecha_destino_recorrido`, `id_estacion_destino`, `nombre_estacion_destino`, `direccion_estacion_destino`, `long_estacion_destino`, `lat_estacion_destino`, `id_usuario`, `modelo_bicicleta`, `genero`                             | `%Y-%m-%d %H:%M:%S` | Segundos                                            | Sí           |

Archivos de usuarios:

| Año  | Archivo                     | Columnas originales                                                       | Formatos de fecha y hora   | Géneros observados        |
| ---- | --------------------------- | ------------------------------------------------------------------------- | -------------------------- | ------------------------- |
| 2016 | `usuarios-ecobici-2016.csv` | `id_usuario`, `genero_usuario`, `edad_usuario`, `fecha_alta`, `hora_alta` | `%m-%d-%y` y `%I:%M:%S %p` | `M`, `F`                  |
| 2019 | `usuarios_ecobici_2019.csv` | `ID_usuario`, `genero_usuario`, `edad_usuario`, `fecha_alta`, `hora_alta` | `%Y-%m-%d` y `%H:%M:%S`    | `MALE`, `FEMALE`, `OTHER` |
| 2024 | `usuarios_ecobici_2024.csv` | `id_usuario`, `genero_usuario`, `edad_usuario`, `fecha_alta`, `hora_alta` | `%Y-%m-%d` y `%H:%M:%S`    | `MALE`, `FEMALE`, `OTHER` |

El conteo exacto obtenido al leer las filas CSV fue:

| Entidad    |    2016 |      2019 |      2024 |
| ---------- | ------: | --------: | --------: |
| Recorridos | 596.807 | 6.217.004 | 3.559.284 |
| Usuarios   |  39.481 |    83.600 |   197.077 |

Los conteos Bronze de cada ejecución se muestran en consola.

En la ejecución completa, 93.555 viajes de 2016 no tienen `fecha_destino_recorrido`; por la regla de calidad quedan en `FECHA_INVALIDA`. Este conjunto representa el 15,68% de los registros de viajes 2016.

## Mapeos y criterios de transformación

- Los nombres originales se mapean al esquema canónico documentado en `src/silver.py`. Los identificadores de 2019 con sufijo `BAEcobici` y los de 2024 con sufijo `.0` se normalizan como texto sin esos sufijos.
- Los viajes 2016 no tienen identificador. Se genera `2016-<número de fila>` usando el orden estable del CSV, para contar y conservar cada registro de forma determinista. No equivale a un ID de negocio y no permite identificar duplicados de origen en ese año.
- `id_usuario` queda nulo para recorridos 2016 porque la fuente de viajes no lo incluye.
- La duración Silver se calcula como la diferencia entre fecha/hora de fin e inicio; no se confía en la duración de origen, que tiene formatos y unidades distintos.
- Los géneros `F`/`FEMALE`/`FEMENINO` se convierten en `F`, `M`/`MALE`/
  `MASCULINO` en `M`, `OTHER`/`OTRO`/`X` en `OTRO`; los demás valores quedan como `DESCONOCIDO`.
- Los registros de viajes reciben únicamente el primer motivo de cuarentena según el orden definido en la consigna. La conciliación se comprueba por año.
- Los usuarios sin ID se eliminan; para cada ID repetido se conserva la fecha de alta más reciente. Edades fuera del intervalo inclusivo 16–90 quedan nulas.
- El CSV 2019 tiene un encabezado de género mal codificado y anomalías en campos de coordenadas de destino. Ninguno se necesita para las columnas canónicas obligatorias; las fuentes Bronze se conservan sin corregir.

## Idempotencia y ejecución

La ingesta y cada etapa vuelven a escribir las tablas de salida desde sus fuentes inmediatas. El ID sintético 2016 depende del orden original de filas y, por lo tanto, se mantiene estable mientras el archivo de origen no cambie.

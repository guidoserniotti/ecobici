"""Capa Gold: modelo estrella a partir de las tablas Silver."""

from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.bronze import TAMANO_BLOQUE


DIAS_SEMANA = (
    "lunes",
    "martes",
    "miércoles",
    "jueves",
    "viernes",
    "sábado",
    "domingo",
)

ESQUEMA_FACT = pa.schema(
    [
        pa.field("id_viaje", pa.string()),
        pa.field("fecha_key", pa.int64()),
        pa.field("hora_inicio", pa.int64()),
        pa.field("id_estacion_origen", pa.int64()),
        pa.field("id_estacion_destino", pa.int64()),
        pa.field("id_usuario", pa.string()),
        pa.field("duracion_min", pa.float64()),
        pa.field("es_circular", pa.bool_()),
    ]
)


def _leer_bloques(ruta: Path):
    parquet = pq.ParquetFile(ruta)
    for bloque in parquet.iter_batches(batch_size=TAMANO_BLOQUE):
        yield bloque.to_pandas()


def _escribir_bloque(
    escritor: pq.ParquetWriter | None, ruta: Path, df: pd.DataFrame
) -> pq.ParquetWriter:
    if escritor is None:
        escritor = pq.ParquetWriter(ruta, ESQUEMA_FACT)
    tabla = pa.Table.from_pandas(df, schema=ESQUEMA_FACT, preserve_index=False)
    escritor.write_table(tabla)
    return escritor


def _crear_dim_fecha(fecha_min: pd.Timestamp | None, fecha_max: pd.Timestamp | None):
    columnas = [
        "fecha_key",
        "fecha",
        "anio",
        "mes",
        "dia",
        "dia_semana",
        "es_fin_de_semana",
    ]
    if fecha_min is None or fecha_max is None:
        return pd.DataFrame(
            {
                "fecha_key": pd.Series(dtype="int64"),
                "fecha": pd.Series(dtype="datetime64[ns]"),
                "anio": pd.Series(dtype="int64"),
                "mes": pd.Series(dtype="int64"),
                "dia": pd.Series(dtype="int64"),
                "dia_semana": pd.Series(dtype="string"),
                "es_fin_de_semana": pd.Series(dtype="bool"),
            },
            columns=columnas,
        )

    fechas = pd.date_range(fecha_min.normalize(), fecha_max.normalize(), freq="D")
    return pd.DataFrame(
        {
            "fecha_key": (fechas.year * 10_000 + fechas.month * 100 + fechas.day).astype(
                "int64"
            ),
            "fecha": fechas,
            "anio": fechas.year.astype("int64"),
            "mes": fechas.month.astype("int64"),
            "dia": fechas.day.astype("int64"),
            "dia_semana": pd.Series(
                [DIAS_SEMANA[dia] for dia in fechas.dayofweek], dtype="string"
            ),
            "es_fin_de_semana": (fechas.dayofweek >= 5).astype(bool),
        }
    )


def _actualizar_estaciones(
    estaciones: dict[int, dict], viajes: pd.DataFrame
) -> None:
    origen = viajes[
        ["id_estacion_origen", "nombre_estacion_origen", "anio_fuente"]
    ].rename(
        columns={
            "id_estacion_origen": "id_estacion",
            "nombre_estacion_origen": "nombre_estacion",
        }
    )
    destino = viajes[
        ["id_estacion_destino", "nombre_estacion_destino", "anio_fuente"]
    ].rename(
        columns={
            "id_estacion_destino": "id_estacion",
            "nombre_estacion_destino": "nombre_estacion",
        }
    )
    filas = pd.concat([origen, destino], ignore_index=True)
    filas = filas.loc[filas["id_estacion"].notna()]
    if filas.empty:
        return

    filas["id_estacion"] = filas["id_estacion"].astype("int64")
    filas = filas.sort_values(
        ["id_estacion", "anio_fuente"], kind="stable"
    )
    for id_estacion, grupo in filas.groupby("id_estacion", sort=False):
        anios = grupo["anio_fuente"]
        nombres = grupo.loc[grupo["nombre_estacion"].notna()]
        nombre_reciente = nombres.iloc[-1]["nombre_estacion"] if not nombres.empty else pd.NA
        ultimo_anio_nombre = (
            int(nombres.iloc[-1]["anio_fuente"]) if not nombres.empty else -1
        )
        actual = estaciones.get(int(id_estacion))
        if actual is None:
            estaciones[int(id_estacion)] = {
                "nombre_estacion": nombre_reciente,
                "primer_anio": int(anios.min()),
                "ultimo_anio": int(anios.max()),
                "anio_nombre": ultimo_anio_nombre,
            }
        else:
            actual["primer_anio"] = min(actual["primer_anio"], int(anios.min()))
            actual["ultimo_anio"] = max(actual["ultimo_anio"], int(anios.max()))
            if ultimo_anio_nombre >= actual["anio_nombre"] and ultimo_anio_nombre >= 0:
                actual["nombre_estacion"] = nombre_reciente
                actual["anio_nombre"] = ultimo_anio_nombre


def _crear_dim_usuario(ruta_silver: Path) -> pd.DataFrame:
    usuarios = pd.read_parquet(ruta_silver / "usuarios.parquet")
    edad = usuarios["edad"]
    usuarios["rango_etario"] = pd.cut(
        edad.astype("float64"),
        bins=[15, 25, 35, 50, float("inf")],
        labels=["16-25", "26-35", "36-50", "51+"],
        right=True,
    ).astype("string")
    usuarios.loc[edad.isna(), "rango_etario"] = "DESCONOCIDO"
    usuarios["anio_alta"] = pd.to_datetime(
        usuarios["fecha_alta"], errors="coerce"
    ).dt.year.astype("Int64")
    resultado = usuarios[
        ["id_usuario", "genero", "edad", "rango_etario", "anio_alta"]
    ].copy()
    resultado["id_usuario"] = resultado["id_usuario"].astype("string")
    resultado["genero"] = resultado["genero"].astype("string")
    resultado["edad"] = resultado["edad"].astype("Int64")
    resultado["rango_etario"] = resultado["rango_etario"].astype("string")
    resultado["anio_alta"] = resultado["anio_alta"].astype("Int64")
    return resultado


def ejecutar_gold(ruta_silver: Path, ruta_gold: Path) -> dict:
    """Construye dimensiones y hechos con memoria acotada."""
    ruta_gold.mkdir(parents=True, exist_ok=True)
    ruta_viajes = ruta_silver / "viajes.parquet"
    if not ruta_viajes.is_file():
        raise FileNotFoundError(f"No existe la tabla Silver: {ruta_viajes}")

    fecha_min = None
    fecha_max = None
    estaciones: dict[int, dict] = {}
    escritor = None
    cantidad = 0

    for viajes in _leer_bloques(ruta_viajes):
        inicio = viajes["fecha_hora_inicio"]
        if inicio.notna().any():
            minimo = inicio.min()
            maximo = inicio.max()
            fecha_min = minimo if fecha_min is None else min(fecha_min, minimo)
            fecha_max = maximo if fecha_max is None else max(fecha_max, maximo)

        _actualizar_estaciones(estaciones, viajes)
        hechos = pd.DataFrame(
            {
                "id_viaje": viajes["id_viaje"].astype("string"),
                "fecha_key": (
                    inicio.dt.year * 10_000
                    + inicio.dt.month * 100
                    + inicio.dt.day
                ).astype("int64"),
                "hora_inicio": inicio.dt.hour.astype("int64"),
                "id_estacion_origen": viajes["id_estacion_origen"].astype("Int64"),
                "id_estacion_destino": viajes["id_estacion_destino"].astype("Int64"),
                "id_usuario": viajes["id_usuario"].astype("string"),
                "duracion_min": (viajes["duracion_seg"] / 60).round(1).astype(
                    "float64"
                ),
                "es_circular": (
                    viajes["id_estacion_origen"]
                    == viajes["id_estacion_destino"]
                ).astype(bool),
            }
        )
        escritor = _escribir_bloque(
            escritor, ruta_gold / "fact_viajes.parquet", hechos
        )
        cantidad += len(hechos)

    if escritor is not None:
        escritor.close()
    else:
        vacio = pd.DataFrame(
            {
                "id_viaje": pd.Series(dtype="string"),
                "fecha_key": pd.Series(dtype="int64"),
                "hora_inicio": pd.Series(dtype="int64"),
                "id_estacion_origen": pd.Series(dtype="Int64"),
                "id_estacion_destino": pd.Series(dtype="Int64"),
                "id_usuario": pd.Series(dtype="string"),
                "duracion_min": pd.Series(dtype="float64"),
                "es_circular": pd.Series(dtype="bool"),
            }
        )
        _escribir_bloque(None, ruta_gold / "fact_viajes.parquet", vacio).close()

    dim_fecha = _crear_dim_fecha(fecha_min, fecha_max)
    dim_fecha.to_parquet(ruta_gold / "dim_fecha.parquet", index=False)

    filas_estacion = [
        {
            "id_estacion": id_estacion,
            "nombre_estacion": valores["nombre_estacion"],
            "primer_anio": valores["primer_anio"],
            "ultimo_anio": valores["ultimo_anio"],
        }
        for id_estacion, valores in estaciones.items()
    ]
    dim_estacion = pd.DataFrame(
        filas_estacion,
        columns=[
            "id_estacion",
            "nombre_estacion",
            "primer_anio",
            "ultimo_anio",
        ],
    )
    dim_estacion["id_estacion"] = dim_estacion["id_estacion"].astype("Int64")
    dim_estacion["nombre_estacion"] = dim_estacion["nombre_estacion"].astype("string")
    dim_estacion["primer_anio"] = dim_estacion["primer_anio"].astype("Int64")
    dim_estacion["ultimo_anio"] = dim_estacion["ultimo_anio"].astype("Int64")
    dim_estacion.to_parquet(ruta_gold / "dim_estacion.parquet", index=False)

    dim_usuario = _crear_dim_usuario(ruta_silver)
    dim_usuario.to_parquet(ruta_gold / "dim_usuario.parquet", index=False)

    conteos = {
        "fact_viajes": cantidad,
        "dim_fecha": len(dim_fecha),
        "dim_estacion": len(dim_estacion),
        "dim_usuario": len(dim_usuario),
    }
    print(
        "[Gold] Filas: "
        + ", ".join(f"{nombre}={filas:,}" for nombre, filas in conteos.items())
    )
    return conteos

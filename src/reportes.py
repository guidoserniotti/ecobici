"""Generación de reportes CSV a partir del modelo Gold."""

from collections import defaultdict
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from src.bronze import ANIOS, TAMANO_BLOQUE


def _leer_bloques_fact(ruta: Path):
    parquet = pq.ParquetFile(ruta)
    for bloque in parquet.iter_batches(
        batch_size=TAMANO_BLOQUE,
        columns=[
            "fecha_key",
            "id_estacion_origen",
            "id_estacion_destino",
            "id_usuario",
            "duracion_min",
            "es_circular",
        ],
    ):
        yield bloque.to_pandas()


def _guardar(df: pd.DataFrame, carpeta: Path, nombre: str) -> None:
    df.to_csv(carpeta / nombre, index=False, encoding="utf-8-sig")


def _contar_bronze(ruta_bronze: Path, entidad: str, anio: int) -> int:
    ruta = ruta_bronze / entidad / f"anio={anio}" / "data.parquet"
    if not ruta.is_file():
        raise FileNotFoundError(f"No existe la partición Bronze necesaria: {ruta}")
    return pq.ParquetFile(ruta).metadata.num_rows


def _contar_por_anio(ruta: Path, columna: str) -> dict[int, int]:
    conteos = defaultdict(int)
    if not ruta.is_file():
        raise FileNotFoundError(f"No existe la tabla Silver necesaria: {ruta}")
    parquet = pq.ParquetFile(ruta)
    for lote in parquet.iter_batches(batch_size=TAMANO_BLOQUE, columns=[columna]):
        serie = lote.column(0).to_pandas()
        for anio, cantidad in serie.value_counts(dropna=True).items():
            conteos[int(anio)] += int(cantidad)
    return conteos


def generar_reportes(
    ruta_gold: Path, ruta_bronze: Path | None = None
) -> dict[str, int]:
    """Genera los cinco reportes requeridos en `data/gold/reportes/`."""
    ruta_fact = ruta_gold / "fact_viajes.parquet"
    ruta_fecha = ruta_gold / "dim_fecha.parquet"
    ruta_estacion = ruta_gold / "dim_estacion.parquet"
    ruta_usuario = ruta_gold / "dim_usuario.parquet"
    for ruta in (ruta_fact, ruta_fecha, ruta_estacion, ruta_usuario):
        if not ruta.is_file():
            raise FileNotFoundError(f"No existe una tabla Gold necesaria: {ruta}")

    carpeta = ruta_gold / "reportes"
    carpeta.mkdir(parents=True, exist_ok=True)

    fechas = pd.read_parquet(ruta_fecha, columns=["fecha_key", "anio", "mes"])
    mapa_fecha = fechas.set_index("fecha_key")["anio"].to_dict()
    mapa_mes = fechas.set_index("fecha_key")["mes"].to_dict()

    estaciones = pd.read_parquet(
        ruta_estacion, columns=["id_estacion", "nombre_estacion"]
    )
    mapa_nombre_estacion = estaciones.set_index("id_estacion")[
        "nombre_estacion"
    ].to_dict()

    usuarios = pd.read_parquet(
        ruta_usuario,
        columns=["id_usuario", "genero", "rango_etario"],
    )
    por_mes = defaultdict(int)
    por_estacion = defaultdict(int)
    por_segmento = defaultdict(lambda: [0, 0.0, 0])
    por_circular = defaultdict(lambda: [0, 0])

    for viajes in _leer_bloques_fact(ruta_fact):
        anios = viajes["fecha_key"].map(mapa_fecha)
        meses = viajes["fecha_key"].map(mapa_mes)
        conteo_mes = pd.DataFrame({"anio": anios, "mes": meses}).value_counts()
        for (anio, mes), cantidad in conteo_mes.items():
            por_mes[(int(anio), int(mes))] += int(cantidad)

        por_estacion_bloque = (
            pd.DataFrame(
                {
                    "anio": anios,
                    "id_estacion": viajes["id_estacion_origen"],
                }
            )
            .groupby(["anio", "id_estacion"], dropna=True)
            .size()
        )
        for (anio, id_estacion), cantidad in por_estacion_bloque.items():
            por_estacion[(int(anio), int(id_estacion))] += int(cantidad)

        circular = pd.DataFrame(
            {"anio": anios, "es_circular": viajes["es_circular"]}
        ).groupby("anio", dropna=True)["es_circular"].agg(["size", "sum"])
        for anio, fila in circular.iterrows():
            por_circular[int(anio)][0] += int(fila["size"])
            por_circular[int(anio)][1] += int(fila["sum"])

        detalle = viajes[["id_usuario", "duracion_min"]].merge(
            usuarios, on="id_usuario", how="left", sort=False
        )
        detalle["genero"] = detalle["genero"].fillna("DESCONOCIDO")
        detalle["rango_etario"] = detalle["rango_etario"].fillna("DESCONOCIDO")
        agrupado = detalle.groupby(["rango_etario", "genero"], dropna=False).agg(
            cantidad_viajes=("duracion_min", "size"),
            suma_duracion=("duracion_min", "sum"),
            duraciones_validas=("duracion_min", "count"),
        )
        for (rango, genero), fila in agrupado.iterrows():
            clave = (str(rango), str(genero))
            acumulado = por_segmento[clave]
            acumulado[0] += int(fila["cantidad_viajes"])
            acumulado[1] += float(fila["suma_duracion"])
            acumulado[2] += int(fila["duraciones_validas"])

    df_mes = pd.DataFrame(
        [
            {"anio": anio, "mes": mes, "cantidad_viajes": cantidad}
            for (anio, mes), cantidad in sorted(por_mes.items())
        ],
        columns=["anio", "mes", "cantidad_viajes"],
    )
    _guardar(df_mes, carpeta, "viajes_por_mes.csv")

    filas_top = []
    for (anio, id_estacion), cantidad in por_estacion.items():
        filas_top.append(
            {
                "anio": anio,
                "id_estacion": id_estacion,
                "nombre_estacion": mapa_nombre_estacion.get(id_estacion, pd.NA),
                "cantidad_viajes": cantidad,
            }
        )
    df_top = pd.DataFrame(
        filas_top,
        columns=["anio", "id_estacion", "nombre_estacion", "cantidad_viajes"],
    )
    if not df_top.empty:
        df_top = df_top.sort_values(
            ["anio", "cantidad_viajes", "id_estacion"],
            ascending=[True, False, True],
            kind="stable",
        )
        df_top["ranking"] = df_top.groupby("anio").cumcount() + 1
        df_top = df_top.loc[
            df_top["ranking"] <= 10,
            ["anio", "ranking", "nombre_estacion", "cantidad_viajes"],
        ]
    else:
        df_top = pd.DataFrame(
            columns=["anio", "ranking", "nombre_estacion", "cantidad_viajes"]
        )
    _guardar(df_top, carpeta, "top10_estaciones_por_anio.csv")

    filas_segmento = []
    for (rango, genero), (cantidad, suma, validas) in por_segmento.items():
        promedio = round(suma / validas, 1) if validas else pd.NA
        filas_segmento.append(
            {
                "rango_etario": rango,
                "genero": genero,
                "cantidad_viajes": cantidad,
                "duracion_promedio_min": promedio,
            }
        )
    df_segmento = pd.DataFrame(
        filas_segmento,
        columns=[
            "rango_etario",
            "genero",
            "cantidad_viajes",
            "duracion_promedio_min",
        ],
    ).sort_values(["rango_etario", "genero"], kind="stable")
    _guardar(df_segmento, carpeta, "duracion_por_rango_y_genero.csv")

    filas_circular = []
    for anio, (total, circulares) in sorted(por_circular.items()):
        filas_circular.append(
            {
                "anio": anio,
                "total_viajes": total,
                "viajes_circulares": circulares,
                "porcentaje_circulares": (
                    round(circulares * 100 / total, 2) if total else 0
                ),
            }
        )
    df_circular = pd.DataFrame(
        filas_circular,
        columns=[
            "anio",
            "total_viajes",
            "viajes_circulares",
            "porcentaje_circulares",
        ],
    )
    _guardar(df_circular, carpeta, "viajes_circulares.csv")

    if ruta_bronze is None:
        ruta_bronze = ruta_gold.parent / "bronze"
    ruta_silver = ruta_gold.parent / "silver"
    conteos_silver = _contar_por_anio(
        ruta_silver / "viajes.parquet", "anio_fuente"
    )
    conteos_cuarentena = _contar_por_anio(
        ruta_silver / "viajes_cuarentena.parquet", "anio_fuente"
    )
    filas_calidad = []
    for anio in ANIOS:
        bronze = _contar_bronze(ruta_bronze, "recorridos", anio)
        silver = conteos_silver.get(anio, 0)
        cuarentena = conteos_cuarentena.get(anio, 0)
        total = silver + cuarentena
        if bronze != total:
            raise RuntimeError(
                f"No concilia calidad para {anio}: "
                f"bronze={bronze}, silver={silver}, cuarentena={cuarentena}"
            )
        filas_calidad.append(
            {
                "anio": anio,
                "filas_bronze": bronze,
                "filas_silver": silver,
                "filas_cuarentena": cuarentena,
                "porcentaje_cuarentena": (
                    round(cuarentena * 100 / bronze, 2) if bronze else 0
                ),
            }
        )
    df_calidad = pd.DataFrame(
        filas_calidad,
        columns=[
            "anio",
            "filas_bronze",
            "filas_silver",
            "filas_cuarentena",
            "porcentaje_cuarentena",
        ],
    )
    _guardar(df_calidad, carpeta, "calidad_por_anio.csv")

    conteos = {
        "viajes_por_mes": len(df_mes),
        "top10_estaciones_por_anio": len(df_top),
        "duracion_por_rango_y_genero": len(df_segmento),
        "viajes_circulares": len(df_circular),
        "calidad_por_anio": len(df_calidad),
    }
    print(
        "[Reportes] " + ", ".join(f"{nombre}={filas}" for nombre, filas in conteos.items())
    )
    return conteos

"""Capa Silver: esquema canónico, limpieza y controles de calidad."""

from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.bronze import ANIOS, TAMANO_BLOQUE


ESQUEMA_VIAJES = {
    "id_viaje": "string",
    "fecha_hora_inicio": "datetime64[ns]",
    "fecha_hora_fin": "datetime64[ns]",
    "duracion_seg": "Int64",
    "id_estacion_origen": "Int64",
    "nombre_estacion_origen": "string",
    "id_estacion_destino": "Int64",
    "nombre_estacion_destino": "string",
    "id_usuario": "string",
    "anio_fuente": "Int64",
}

ESQUEMA_USUARIOS = {
    "id_usuario": "string",
    "genero": "string",
    "edad": "Int64",
    "fecha_alta": "datetime64[ns]",
    "anio_fuente": "Int64",
}

MAPEO_VIAJES = {
    2016: {
        "fecha_origen_recorrido": "fecha_hora_inicio",
        "fecha_destino_recorrido": "fecha_hora_fin",
        "id_estacion_origen": "id_estacion_origen",
        "nombre_estacion_origen": "nombre_estacion_origen",
        "id_estacion_destino": "id_estacion_destino",
        "nombre_estacion_destino": "nombre_estacion_destino",
    },
    2019: {
        "Id_recorrido": "id_viaje",
        "fecha_origen_recorrido": "fecha_hora_inicio",
        "fecha_destino_recorrido": "fecha_hora_fin",
        "id_estacion_origen": "id_estacion_origen",
        "nombre_estacion_origen": "nombre_estacion_origen",
        "id_estacion_destino": "id_estacion_destino",
        "nombre_estacion_destino": "nombre_estacion_destino",
        "id_usuario": "id_usuario",
    },
    2024: {
        "id_recorrido": "id_viaje",
        "fecha_origen_recorrido": "fecha_hora_inicio",
        "fecha_destino_recorrido": "fecha_hora_fin",
        "id_estacion_origen": "id_estacion_origen",
        "nombre_estacion_origen": "nombre_estacion_origen",
        "id_estacion_destino": "id_estacion_destino",
        "nombre_estacion_destino": "nombre_estacion_destino",
        "id_usuario": "id_usuario",
    },
}

MAPEO_USUARIOS = {
    2016: {
        "id_usuario": "id_usuario",
        "genero_usuario": "genero",
        "edad_usuario": "edad",
        "fecha_alta": "fecha_alta",
        "hora_alta": "hora_alta",
    },
    2019: {
        "ID_usuario": "id_usuario",
        "genero_usuario": "genero",
        "edad_usuario": "edad",
        "fecha_alta": "fecha_alta",
        "hora_alta": "hora_alta",
    },
    2024: {
        "id_usuario": "id_usuario",
        "genero_usuario": "genero",
        "edad_usuario": "edad",
        "fecha_alta": "fecha_alta",
        "hora_alta": "hora_alta",
    },
}

ESQUEMA_ARROW_VIAJES = pa.schema(
    [
        pa.field("id_viaje", pa.string()),
        pa.field("fecha_hora_inicio", pa.timestamp("ns")),
        pa.field("fecha_hora_fin", pa.timestamp("ns")),
        pa.field("duracion_seg", pa.int64()),
        pa.field("id_estacion_origen", pa.int64()),
        pa.field("nombre_estacion_origen", pa.string()),
        pa.field("id_estacion_destino", pa.int64()),
        pa.field("nombre_estacion_destino", pa.string()),
        pa.field("id_usuario", pa.string()),
        pa.field("anio_fuente", pa.int64()),
    ]
)
ESQUEMA_ARROW_CUARENTENA = ESQUEMA_ARROW_VIAJES.append(
    pa.field("motivo", pa.string())
)
ESQUEMA_ARROW_USUARIOS = pa.schema(
    [
        pa.field("id_usuario", pa.string()),
        pa.field("genero", pa.string()),
        pa.field("edad", pa.int64()),
        pa.field("fecha_alta", pa.timestamp("ns")),
        pa.field("anio_fuente", pa.int64()),
    ]
)


def validar_esquema(
    df: pd.DataFrame, esquema_esperado: dict[str, str]
) -> None:
    """Valida que las columnas y los tipos coincidan exactamente."""
    if list(df.columns) != list(esquema_esperado):
        raise ValueError(
            f"Esquema de columnas incorrecto. "
            f"Esperado={list(esquema_esperado)}, recibido={list(df.columns)}"
        )
    for columna, tipo_esperado in esquema_esperado.items():
        tipo_real = str(df[columna].dtype)
        if tipo_real != tipo_esperado:
            raise TypeError(
                f"Tipo incorrecto en {columna}: "
                f"esperado={tipo_esperado}, recibido={tipo_real}"
            )


def _leer_bloques_parquet(ruta: Path):
    parquet = pq.ParquetFile(ruta)
    for bloque in parquet.iter_batches(batch_size=TAMANO_BLOQUE):
        yield bloque.to_pandas()


def _texto_columna(df: pd.DataFrame, columna: str) -> pd.Series:
    if columna not in df:
        return pd.Series(pd.NA, index=df.index, dtype="string")
    return df[columna].astype("string").str.strip()


def _normalizar_identificador(valores: pd.Series) -> pd.Series:
    resultado = valores.astype("string").str.strip()
    resultado = resultado.str.replace(r"(?i)BAEcobici$", "", regex=True)
    resultado = resultado.str.replace(r"\.0$", "", regex=True)
    return resultado.mask(resultado.eq(""))


def _normalizar_nombre(valores: pd.Series) -> pd.Series:
    return (
        valores.astype("string")
        .str.strip()
        .str.upper()
        .str.replace(r"\s+", " ", regex=True)
        .mask(valores.isna())
    )


def _transformar_viajes(
    bloque: pd.DataFrame, anio: int, fila_inicial: int
) -> pd.DataFrame:
    mapeo = MAPEO_VIAJES[anio]
    columnas_faltantes = set(mapeo) - set(bloque.columns)
    if columnas_faltantes:
        raise ValueError(
            f"Faltan columnas de viajes para {anio}: {sorted(columnas_faltantes)}"
        )

    df = bloque.rename(columns=mapeo)
    inicio = pd.to_datetime(
        _texto_columna(df, "fecha_hora_inicio"),
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )
    fin = pd.to_datetime(
        _texto_columna(df, "fecha_hora_fin"),
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )

    if "id_viaje" in df:
        ids = _normalizar_identificador(_texto_columna(df, "id_viaje"))
    else:
        ids = pd.Series(pd.NA, index=df.index, dtype="string")
    ids_faltantes = ids.isna()
    secuencia = pd.Series(
        range(fila_inicial, fila_inicial + len(df)), index=df.index
    )
    ids = ids.mask(ids_faltantes, secuencia.astype("string").radd(f"{anio}-"))

    usuario = (
        _normalizar_identificador(_texto_columna(df, "id_usuario"))
        if "id_usuario" in df
        else pd.Series(pd.NA, index=df.index, dtype="string")
    )

    duracion = (fin - inicio).dt.total_seconds().round().astype("Int64")
    viajes = pd.DataFrame(
        {
            "id_viaje": ids.astype("string"),
            "fecha_hora_inicio": inicio,
            "fecha_hora_fin": fin,
            "duracion_seg": duracion,
            "id_estacion_origen": pd.to_numeric(
                _normalizar_identificador(
                    _texto_columna(df, "id_estacion_origen")
                ),
                errors="coerce",
            ).astype("Int64"),
            "nombre_estacion_origen": _normalizar_nombre(
                _texto_columna(df, "nombre_estacion_origen")
            ).astype("string"),
            "id_estacion_destino": pd.to_numeric(
                _normalizar_identificador(
                    _texto_columna(df, "id_estacion_destino")
                ),
                errors="coerce",
            ).astype("Int64"),
            "nombre_estacion_destino": _normalizar_nombre(
                _texto_columna(df, "nombre_estacion_destino")
            ).astype("string"),
            "id_usuario": usuario.astype("string"),
            "anio_fuente": pd.Series(anio, index=df.index, dtype="Int64"),
        },
        index=df.index,
    )
    validar_esquema(viajes, ESQUEMA_VIAJES)
    return viajes


def _aplicar_calidad(
    df: pd.DataFrame, ids_previos: set[str]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    ids = df["id_viaje"]
    duplicado = ids.isin(ids_previos) | ids.duplicated(keep="first")
    ids_previos.update(ids.dropna().tolist())

    motivo = pd.Series(pd.NA, index=df.index, dtype="string")
    reglas = [
        (
            "FECHA_INVALIDA",
            df["fecha_hora_inicio"].isna() | df["fecha_hora_fin"].isna(),
        ),
        (
            "ESTACION_NULA",
            df["id_estacion_origen"].isna()
            | df["id_estacion_destino"].isna(),
        ),
        (
            "FIN_ANTERIOR_A_INICIO",
            df["fecha_hora_fin"] < df["fecha_hora_inicio"],
        ),
        (
            "DURACION_MAYOR_24H",
            (df["duracion_seg"] > 86_400) | (df["duracion_seg"] < 0),
        ),
        ("DUPLICADO", duplicado),
    ]
    for nombre, condicion in reglas:
        motivo = motivo.mask(motivo.isna() & condicion.fillna(False), nombre)

    validos = df.loc[motivo.isna()].copy()
    cuarentena = df.loc[motivo.notna()].copy()
    cuarentena["motivo"] = motivo.loc[motivo.notna()]
    return validos, cuarentena


def _guardar_tabla_viajes(
    escritor: pq.ParquetWriter | None, ruta: Path, df: pd.DataFrame, esquema: pa.Schema
):
    if escritor is None:
        escritor = pq.ParquetWriter(ruta, esquema)
    tabla = pa.Table.from_pandas(df, schema=esquema, preserve_index=False)
    escritor.write_table(tabla)
    return escritor


def _transformar_usuarios(bloque: pd.DataFrame, anio: int) -> pd.DataFrame:
    mapeo = MAPEO_USUARIOS[anio]
    faltantes = set(mapeo) - set(bloque.columns)
    if faltantes:
        raise ValueError(
            f"Faltan columnas de usuarios para {anio}: {sorted(faltantes)}"
        )
    df = bloque.rename(columns=mapeo)

    fecha_texto = _texto_columna(df, "fecha_alta")
    hora_texto = _texto_columna(df, "hora_alta")
    formato = "%m-%d-%y %I:%M:%S %p" if anio == 2016 else "%Y-%m-%d %H:%M:%S"
    fecha_alta = pd.to_datetime(
        fecha_texto + " " + hora_texto, format=formato, errors="coerce"
    )

    genero_original = _texto_columna(df, "genero").str.upper()
    genero = genero_original.map(
        {
            "F": "F",
            "FEMALE": "F",
            "FEMENINO": "F",
            "M": "M",
            "MALE": "M",
            "MASCULINO": "M",
            "OTHER": "OTRO",
            "OTRO": "OTRO",
            "X": "OTRO",
        }
    ).fillna("DESCONOCIDO").astype("string")

    edad = pd.to_numeric(_texto_columna(df, "edad"), errors="coerce")
    edad = edad.where(edad.between(16, 90)).astype("Int64")
    return pd.DataFrame(
        {
            "id_usuario": _normalizar_identificador(
                _texto_columna(df, "id_usuario")
            ).astype("string"),
            "genero": genero,
            "edad": edad,
            "fecha_alta": fecha_alta,
            "anio_fuente": pd.Series(anio, index=df.index, dtype="Int64"),
        },
        index=df.index,
    )


def _ejecutar_viajes(
    ruta_bronze: Path, ruta_silver: Path
) -> tuple[dict[int, dict[str, int]], dict[str, int]]:
    ruta_salida = ruta_silver / "viajes.parquet"
    ruta_cuarentena = ruta_silver / "viajes_cuarentena.parquet"
    escritor_viajes = None
    escritor_cuarentena = None
    ids_previos: set[str] = set()
    conteos = {anio: {"bronze": 0, "silver": 0, "cuarentena": 0} for anio in ANIOS}
    filas_por_anio = {anio: 0 for anio in ANIOS}

    for anio in ANIOS:
        ruta = ruta_bronze / "recorridos" / f"anio={anio}" / "data.parquet"
        if not ruta.is_file():
            raise FileNotFoundError(f"No existe la partición Bronze: {ruta}")
        for bloque in _leer_bloques_parquet(ruta):
            viajes = _transformar_viajes(bloque, anio, filas_por_anio[anio])
            filas_por_anio[anio] += len(viajes)
            validos, cuarentena = _aplicar_calidad(viajes, ids_previos)
            escritor_viajes = _guardar_tabla_viajes(
                escritor_viajes, ruta_salida, validos, ESQUEMA_ARROW_VIAJES
            )
            escritor_cuarentena = _guardar_tabla_viajes(
                escritor_cuarentena,
                ruta_cuarentena,
                cuarentena,
                ESQUEMA_ARROW_CUARENTENA,
            )

            conteos[anio]["bronze"] += len(viajes)
            conteos[anio]["silver"] += len(validos)
            conteos[anio]["cuarentena"] += len(cuarentena)

    if escritor_viajes is not None:
        escritor_viajes.close()
    else:
        vacio = pd.DataFrame(
            {
                columna: pd.Series(dtype=tipo)
                for columna, tipo in ESQUEMA_VIAJES.items()
            }
        )
        escritor_viajes = _guardar_tabla_viajes(
            None, ruta_salida, vacio, ESQUEMA_ARROW_VIAJES
        )
        escritor_viajes.close()

    if escritor_cuarentena is not None:
        escritor_cuarentena.close()
    else:
        vacio = pd.DataFrame(
            {
                **{
                    columna: pd.Series(dtype=tipo)
                    for columna, tipo in ESQUEMA_VIAJES.items()
                },
                "motivo": pd.Series(dtype="string"),
            }
        )
        escritor_cuarentena = _guardar_tabla_viajes(
            None, ruta_cuarentena, vacio, ESQUEMA_ARROW_CUARENTENA
        )
        escritor_cuarentena.close()

    for anio, conteo in conteos.items():
        if conteo["bronze"] != conteo["silver"] + conteo["cuarentena"]:
            raise RuntimeError(f"No concilian las filas de viajes de {anio}: {conteo}")
    return conteos, filas_por_anio


def _ejecutar_usuarios(ruta_bronze: Path, ruta_silver: Path) -> int:
    bloques = []
    for anio in ANIOS:
        ruta = ruta_bronze / "usuarios" / f"anio={anio}" / "data.parquet"
        if not ruta.is_file():
            raise FileNotFoundError(f"No existe la partición Bronze: {ruta}")
        for bloque in _leer_bloques_parquet(ruta):
            bloques.append(_transformar_usuarios(bloque, anio))

    usuarios = pd.concat(bloques, ignore_index=True)
    usuarios = usuarios.loc[usuarios["id_usuario"].notna()].copy()
    usuarios = usuarios.sort_values(
        "fecha_alta", kind="stable", na_position="first"
    )
    usuarios = usuarios.drop_duplicates("id_usuario", keep="last")
    usuarios = usuarios.reset_index(drop=True)
    validar_esquema(usuarios, ESQUEMA_USUARIOS)
    ruta_salida = ruta_silver / "usuarios.parquet"
    tabla = pa.Table.from_pandas(
        usuarios, schema=ESQUEMA_ARROW_USUARIOS, preserve_index=False
    )
    pq.write_table(tabla, ruta_salida)
    return len(usuarios)


def ejecutar_silver(ruta_bronze: Path, ruta_silver: Path) -> dict:
    """Unifica Bronze, separa registros inválidos y valida conciliaciones."""
    ruta_silver.mkdir(parents=True, exist_ok=True)
    print("[Silver] Transformando viajes y aplicando controles...")
    conteos, _ = _ejecutar_viajes(ruta_bronze, ruta_silver)
    print("[Silver] Transformando y consolidando usuarios...")
    total_usuarios = _ejecutar_usuarios(ruta_bronze, ruta_silver)

    for anio, conteo in conteos.items():
        print(
            f"[Silver] {anio}: bronze={conteo['bronze']:,}, "
            f"silver={conteo['silver']:,}, "
            f"cuarentena={conteo['cuarentena']:,}"
        )
    print(f"[Silver] Usuarios únicos: {total_usuarios:,}")
    return {"viajes_por_anio": conteos, "usuarios": total_usuarios}

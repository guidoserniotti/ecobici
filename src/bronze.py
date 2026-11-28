"""Capa Bronze: copia fiel de los archivos originales a Parquet."""

from datetime import datetime
from pathlib import Path
import zipfile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


ANIOS = (2016, 2019, 2024)
TAMANO_BLOQUE = 100_000
CODIFICACION = "utf-8-sig"


def seleccionar_csv_zip(ruta: Path) -> str:
    """Selecciona el archivo CSV útil dentro de un ZIP."""
    with zipfile.ZipFile(ruta, "r") as archivo_zip:
        candidatos = [
            nombre
            for nombre in archivo_zip.namelist()
            if nombre.lower().endswith(".csv")
            and "__macosx" not in nombre.lower()
            and not Path(nombre).name.startswith(".")
        ]
    if not candidatos:
        raise ValueError(f"No se encontró un archivo CSV dentro de {ruta.name}")
    if len(candidatos) > 1:
        raise ValueError(
            f"{ruta.name} contiene varios CSV: {candidatos}. "
            "Debe documentarse y elegirse el archivo correcto."
        )
    return candidatos[0]


def _escribir_csv_en_parquet(
    archivo_csv, ruta_origen: Path, anio: int, destino: Path
) -> int:
    """Convierte un flujo CSV a un único Parquet usando memoria acotada."""
    carpeta = destino / f"anio={anio}"
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta_salida = carpeta / "data.parquet"
    fecha_ingesta = datetime.now().isoformat(timespec="seconds")
    escritor = None
    filas = 0

    bloques = pd.read_csv(
        archivo_csv,
        dtype=str,
        encoding=CODIFICACION,
        chunksize=TAMANO_BLOQUE,
    )
    for bloque in bloques:
        bloque["_archivo_origen"] = ruta_origen.name
        bloque["_fecha_ingesta"] = fecha_ingesta
        bloque["_anio"] = str(anio)
        bloque = bloque.astype("string")
        tabla = pa.Table.from_pandas(bloque, preserve_index=False)
        if escritor is None:
            escritor = pq.ParquetWriter(ruta_salida, tabla.schema)
        escritor.write_table(tabla)
        filas += len(bloque)

    if escritor is None:
        columnas = pd.read_csv(
            archivo_csv, dtype=str, encoding=CODIFICACION, nrows=0
        ).columns.tolist()
        vacio = pd.DataFrame(
            {
                columna: pd.Series(dtype="string")
                for columna in columnas
            }
        )
        vacio["_archivo_origen"] = pd.Series(dtype="string")
        vacio["_fecha_ingesta"] = pd.Series(dtype="string")
        vacio["_anio"] = pd.Series(dtype="string")
        tabla = pa.Table.from_pandas(vacio, preserve_index=False)
        pq.write_table(tabla, ruta_salida)
    else:
        escritor.close()

    return filas


def ingestar_recorridos(ruta: Path, anio: int, destino: Path) -> int:
    """Lee recorridos directamente desde el CSV alojado en el ZIP."""
    nombre_csv = seleccionar_csv_zip(ruta)
    with zipfile.ZipFile(ruta, "r") as archivo_zip:
        with archivo_zip.open(nombre_csv) as archivo_csv:
            return _escribir_csv_en_parquet(
                archivo_csv, ruta, anio, destino / "recorridos"
            )


def ingestar_usuarios(ruta: Path, anio: int, destino: Path) -> int:
    """Lee el CSV de usuarios y escribe una partición Bronze."""
    with ruta.open("rb") as archivo_csv:
        return _escribir_csv_en_parquet(
            archivo_csv, ruta, anio, destino / "usuarios"
        )


def _buscar_archivo(ruta_raw: Path, tipo: str, anio: int, extension: str) -> Path:
    candidatos = [
        ruta
        for ruta in ruta_raw.iterdir()
        if ruta.is_file()
        and ruta.suffix.lower() == extension
        and str(anio) in ruta.name
        and tipo in ruta.name.lower()
    ]
    if len(candidatos) != 1:
        raise FileNotFoundError(
            f"Se esperaba un único archivo de {tipo} {anio} en {ruta_raw}; "
            f"se encontraron: {[ruta.name for ruta in candidatos]}"
        )
    return candidatos[0]


def ejecutar_bronze(ruta_raw: Path, ruta_bronze: Path) -> dict[str, int]:
    """Ingesta los seis archivos originales de los años configurados."""
    if not ruta_raw.is_dir():
        raise FileNotFoundError(f"No existe la carpeta de datos originales: {ruta_raw}")

    conteos = {}
    for anio in ANIOS:
        recorrido = _buscar_archivo(ruta_raw, "recorrido", anio, ".zip")
        usuario = _buscar_archivo(ruta_raw, "usuario", anio, ".csv")

        print(f"[Bronze] Procesando recorridos {anio}: {recorrido.name}")
        conteos[f"recorridos_{anio}"] = ingestar_recorridos(
            recorrido, anio, ruta_bronze
        )
        print(
            f"[Bronze] {anio}: {conteos[f'recorridos_{anio}']:,} filas "
            "de recorridos"
        )

        print(f"[Bronze] Procesando usuarios {anio}: {usuario.name}")
        conteos[f"usuarios_{anio}"] = ingestar_usuarios(
            usuario, anio, ruta_bronze
        )
        print(
            f"[Bronze] {anio}: {conteos[f'usuarios_{anio}']:,} filas de usuarios"
        )

    return conteos

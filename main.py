"""Orquestador del pipeline Ecobici."""

from pathlib import Path
import time
from typing import Callable

from src.bronze import ejecutar_bronze
from src.silver import ejecutar_silver
from src.gold import ejecutar_gold
from src.reportes import generar_reportes


RAIZ = Path(__file__).resolve().parent
RUTA_RAW = RAIZ / "data" / "raw"
RUTA_BRONZE = RAIZ / "data" / "bronze"
RUTA_SILVER = RAIZ / "data" / "silver"
RUTA_GOLD = RAIZ / "data" / "gold"


def _ejecutar_etapa(nombre: str, accion: Callable[[], object]) -> None:
    """Ejecuta una etapa y registra su duración."""
    inicio = time.perf_counter()
    print(f"[Pipeline] Ejecutando capa {nombre}...")
    accion()
    duracion = time.perf_counter() - inicio
    print(f"[Pipeline] Capa {nombre} finalizada en {duracion:.2f} segundos")


def main() -> None:
    """Ejecuta el pipeline completo de principio a fin."""
    inicio = time.perf_counter()
    print("[Pipeline] Inicio")

    _ejecutar_etapa("Bronze", lambda: ejecutar_bronze(RUTA_RAW, RUTA_BRONZE))
    _ejecutar_etapa("Silver", lambda: ejecutar_silver(RUTA_BRONZE, RUTA_SILVER))
    _ejecutar_etapa("Gold", lambda: ejecutar_gold(RUTA_SILVER, RUTA_GOLD))
    _ejecutar_etapa(
        "Reportes", lambda: generar_reportes(RUTA_GOLD, RUTA_BRONZE)
    )

    duracion = time.perf_counter() - inicio
    print(f"[Pipeline] Finalizado en {duracion:.2f} segundos")


if __name__ == "__main__":
    main()

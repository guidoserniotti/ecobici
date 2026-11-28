# Pipeline Ecobici

Lakehouse local de tres capas para los viajes de Ecobici de 2016, 2019 y 2024.

## Requisitos

- Python 3.10 o superior
- Windows recomendado
- Dependencias: `pandas` y `pyarrow`

## Instalación

Desde la raíz del proyecto:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## Datos

Colocar los seis archivos originales sin modificar en `data/raw/`:

- tres ZIP de recorridos, cada uno con el año en el nombre;
- tres CSV de usuarios, cada uno con el año en el nombre.

No descomprimir ni editar los archivos originales.

## Ejecución

```powershell
python main.py
```

El pipeline está diseñado para sobrescribir los resultados de cada año. No se deben modificar los archivos de `data/raw/`.

La ingesta y transformación de recorridos se procesa por bloques para limitar el uso de memoria. Las fechas e IDs se normalizan en Silver y Gold genera las dimensiones, los hechos y los cinco CSV de entrega.

## Estado

El perfilado y las capas Bronze, Silver y Gold, además de los cinco reportes, están implementados para los seis archivos descritos en `DECISIONES.md`.

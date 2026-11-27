"""Generador masivo de ventas simuladas (Unidad 4).

Usa NumPy para producir los números aleatorios y Polars para armar el DataFrame y
exportarlo a data/ventas.parquet con .write_parquet().

Los productos y precios salen de data/productos.csv (los reales de la tienda).

Uso:
    python generar_parquet.py                    # 1,500,000 registros
    python generar_parquet.py --registros 2000000
"""
import argparse
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from backend.esquema import ENCABEZADOS_VENTAS, ESQUEMA_VENTAS

RAIZ = Path(__file__).resolve().parent
PRODUCTOS_CSV = RAIZ / "data" / "productos.csv"
VENTAS_PARQUET = RAIZ / "data" / "ventas.parquet"


def generar(n: int, productos_csv: Path = PRODUCTOS_CSV, salida: Path = VENTAS_PARQUET,
            semilla: int = 42, dias: int = 365) -> pl.DataFrame:
    """Genera n ventas simuladas y las guarda en `salida` (Parquet comprimido)."""
    productos = pl.read_csv(productos_csv)
    if productos.is_empty():
        raise SystemExit("data/productos.csv no tiene productos: no hay nada que simular.")

    rng = np.random.default_rng(semilla)
    nombres = productos["nombre"].to_numpy()
    precios = productos["precio"].cast(pl.Float64).to_numpy()

    # Popularidad desigual: algunos productos se venden mucho más que otros
    pesos = rng.dirichlet(np.ones(len(nombres)) * 2.0)
    idx = rng.choice(len(nombres), size=n, p=pesos)

    cantidad = rng.integers(1, 6, size=n)                       # 1 a 5 piezas por venta

    # Fechas aleatorias dentro de los últimos `dias` días, hasta ayer a las 23:59:59
    fin = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    inicio = fin - timedelta(days=dias)
    segundos = rng.integers(0, int((fin - inicio).total_seconds()), size=n)
    segundos.sort()                                              # el historial queda en orden cronológico
    # datetime64 trata la fecha "tal cual" (sin convertir por zona horaria), igual que Polars
    inicio_us = int(np.datetime64(inicio, "us").astype(np.int64))
    fecha_us = inicio_us + segundos.astype(np.int64) * 1_000_000

    df = pl.DataFrame({
        "id_venta": np.arange(1, n + 1, dtype=np.int64),
        "fecha": fecha_us,
        "producto": nombres[idx],
        "precio": precios[idx],
        "cantidad": cantidad.astype(np.int64),
    }).with_columns(
        pl.col("fecha").cast(pl.Datetime("us")),
        monto_total=(pl.col("precio") * pl.col("cantidad")).round(2),
    ).select(ENCABEZADOS_VENTAS).cast(ESQUEMA_VENTAS)

    salida.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(salida, compression="zstd")
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Genera ventas.parquet con ventas simuladas")
    parser.add_argument("--registros", type=int, default=1_500_000,
                        help="cantidad de ventas a simular (recomendado: 1,000,000 a 2,000,000)")
    parser.add_argument("--semilla", type=int, default=42, help="semilla aleatoria (reproducible)")
    args = parser.parse_args()

    t0 = time.perf_counter()
    df = generar(args.registros, semilla=args.semilla)
    seg = time.perf_counter() - t0
    mb = VENTAS_PARQUET.stat().st_size / 1_048_576
    print(f"Listo: {df.height:,} ventas -> {VENTAS_PARQUET} ({mb:.1f} MB) en {seg:.1f} s")
    print(f"Ingresos simulados: ${df['monto_total'].sum():,.2f}")
    print(f"Esquema: {dict(df.schema)}")


if __name__ == "__main__":
    main()

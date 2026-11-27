"""Esquema único de ventas.

Se usa tanto para leer ventas.csv como para escribir ventas.parquet, de modo que las
columnas y los tipos de datos sean EXACTAMENTE los mismos en ambos archivos.
"""
import polars as pl

ESQUEMA_VENTAS = {
    "id_venta": pl.Int64,
    "fecha": pl.Datetime("us"),
    "producto": pl.String,
    "precio": pl.Float64,
    "cantidad": pl.Int64,
    "monto_total": pl.Float64,
}

ENCABEZADOS_VENTAS = list(ESQUEMA_VENTAS)
FORMATO_FECHA = "%Y-%m-%d %H:%M:%S"

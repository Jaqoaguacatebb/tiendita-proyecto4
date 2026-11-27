"""Backend de la Tiendita de Maquillaje (Proyecto 4: Big Data 24/7).

Unidad 1: API REST (FastAPI) + cliente web.
Unidad 2: validación Pydantic, errores HTTP (400/404/500) y asyncio.Lock().
Unidad 3: inventario en productos.csv, ventas en ventas.csv, dashboard Chart.js.
Unidad 4: histórico en ventas.parquet, consultas con Polars (unión virtual Parquet + CSV)
          y corte de caja automático con APScheduler.
"""
import asyncio
import csv
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import polars as pl
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend.esquema import ENCABEZADOS_VENTAS, ESQUEMA_VENTAS, FORMATO_FECHA

log = logging.getLogger("tiendita")
logging.basicConfig(level=logging.INFO)

BASE_DIR = Path(__file__).resolve().parent.parent
# DATA_DIR se puede sobreescribir (lo usan las pruebas para no tocar los archivos reales)
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE_DIR / "data"))
PRODUCTOS_CSV = DATA_DIR / "productos.csv"
VENTAS_CSV = DATA_DIR / "ventas.csv"
VENTAS_PARQUET = DATA_DIR / "ventas.parquet"
FRONTEND_DIR = BASE_DIR / "frontend"

CAMPOS_PRODUCTOS = ["id", "nombre", "precio", "cantidad"]

# Corte de caja: por intervalo de minutos (demo en clase) o por expresión cron diaria.
# Ejemplos:  CORTE_INTERVALO_MIN=1      |      CORTE_CRON="59 23 * * *"  (todos los días 23:59)
CORTE_INTERVALO_MIN = float(os.environ.get("CORTE_INTERVALO_MIN", "2"))
CORTE_CRON = os.environ.get("CORTE_CRON", "").strip()

# Un solo cerrojo protege productos.csv, ventas.csv y ventas.parquet
lock = asyncio.Lock()
scheduler: AsyncIOScheduler | None = None
siguiente_id_venta: int | None = None   # se calcula una vez; no se relee el Parquet en cada compra
ultimo_corte: dict | None = None


# ====================================================================== productos (CSV)
def asegurar_archivos() -> None:
    """Crea los CSV con su encabezado si no existen."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for ruta, campos in ((PRODUCTOS_CSV, CAMPOS_PRODUCTOS), (VENTAS_CSV, ENCABEZADOS_VENTAS)):
        if not ruta.exists():
            with open(ruta, "w", newline="", encoding="utf-8") as f:
                csv.writer(f, lineterminator="\n").writerow(campos)


def _numero(texto: str) -> float | int:
    valor = float(texto)
    return int(valor) if valor.is_integer() else valor


def leer_productos() -> list[dict]:
    asegurar_archivos()
    with open(PRODUCTOS_CSV, newline="", encoding="utf-8") as f:
        return [{"id": int(r["id"]), "nombre": r["nombre"], "precio": _numero(r["precio"]),
                 "cantidad": int(r["cantidad"])} for r in csv.DictReader(f)]


def escribir_productos(productos: list[dict]) -> None:
    """Reescribe completo productos.csv (se usa al comprar, crear y eliminar)."""
    with open(PRODUCTOS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS_PRODUCTOS, lineterminator="\n")
        w.writeheader()
        w.writerows(productos)


# ====================================================================== ventas (CSV + Parquet)
def registrar_venta(id_venta: int, producto: dict, cantidad: int) -> None:
    """Agrega ÚNICAMENTE la nueva fila al final de ventas.csv (ventas.parquet no se toca)."""
    asegurar_archivos()
    with open(VENTAS_CSV, "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerow([
            id_venta,
            datetime.now().strftime(FORMATO_FECHA),
            producto["nombre"],
            producto["precio"],
            cantidad,
            round(producto["precio"] * cantidad, 2),
        ])


def _con_esquema(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Fuerza columnas y tipos idénticos antes de concatenar."""
    return lf.select([pl.col(c).cast(t) for c, t in ESQUEMA_VENTAS.items()])


def scan_historico() -> pl.LazyFrame | None:
    return _con_esquema(pl.scan_parquet(VENTAS_PARQUET)) if VENTAS_PARQUET.exists() else None


def scan_turno() -> pl.LazyFrame:
    asegurar_archivos()
    return pl.scan_csv(VENTAS_CSV, schema=ESQUEMA_VENTAS)


def ventas_virtuales() -> pl.LazyFrame:
    """Unión virtual en consulta: Parquet histórico + CSV del turno, solo en RAM (cero duplicados en disco)."""
    historico = scan_historico()
    turno = scan_turno()
    return pl.concat([historico, turno], how="vertical") if historico is not None else turno


async def consultar(construir):
    """Ejecuta una consulta Polars sobre la unión virtual.

    Se hace bajo el lock (para no leer mientras el corte de caja reescribe archivos) y en un hilo
    aparte para no bloquear el event loop; Polars reparte el trabajo entre todos los núcleos.
    """
    async with lock:
        return await asyncio.to_thread(lambda: construir(ventas_virtuales()))


def _calcular_siguiente_id() -> int:
    maximo = ventas_virtuales().select(pl.col("id_venta").max()).collect().item()
    return int(maximo or 0) + 1


# ====================================================================== corte de caja
def _corte_sincrono() -> int:
    """Fusiona ventas.csv dentro de ventas.parquet y deja ventas.csv solo con encabezados.
    Debe llamarse con el lock tomado. Devuelve cuántas ventas archivó."""
    pendientes = scan_turno().collect()
    n = pendientes.height
    if n == 0:
        return 0
    historico = scan_historico()
    fusion = pl.concat([historico, pendientes.lazy()]) if historico is not None else pendientes.lazy()
    temporal = VENTAS_PARQUET.with_suffix(".parquet.tmp")
    fusion.collect().write_parquet(temporal, compression="zstd")
    os.replace(temporal, VENTAS_PARQUET)           # reemplazo atómico: nunca queda un Parquet a medias
    with open(VENTAS_CSV, "w", newline="", encoding="utf-8") as f:   # vaciar: solo encabezados
        csv.writer(f, lineterminator="\n").writerow(ENCABEZADOS_VENTAS)
    return n


async def corte_de_caja(origen: str = "automático") -> dict:
    global ultimo_corte
    async with lock:
        archivadas = await asyncio.to_thread(_corte_sincrono)
    ultimo_corte = {"hora": datetime.now().strftime(FORMATO_FECHA), "ventas_archivadas": archivadas,
                    "origen": origen}
    log.info("Corte de caja (%s): %d ventas archivadas en ventas.parquet", origen, archivadas)
    return ultimo_corte


@asynccontextmanager
async def lifespan(app: FastAPI):
    """El scheduler vive dentro del ciclo de vida de FastAPI: arranca y se apaga con el servidor."""
    global scheduler
    asegurar_archivos()
    scheduler = AsyncIOScheduler()
    trigger = CronTrigger.from_crontab(CORTE_CRON) if CORTE_CRON else IntervalTrigger(minutes=CORTE_INTERVALO_MIN)
    scheduler.add_job(corte_de_caja, trigger, id="corte_de_caja", max_instances=1, coalesce=True)
    scheduler.start()
    log.info("Corte de caja programado: %s", f"cron '{CORTE_CRON}'" if CORTE_CRON else f"cada {CORTE_INTERVALO_MIN} min")
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="Tiendita de Maquillaje - Proyecto 4", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ====================================================================== modelos
class ProductoNuevo(BaseModel):
    nombre: str = Field(min_length=1)
    precio: float = Field(gt=0)
    cantidad: int = Field(ge=0)


class Compra(BaseModel):
    cantidad: int = Field(default=1, ge=1)


# ====================================================================== CRUD de productos
@app.get("/productos")
async def listar_productos():
    async with lock:
        return leer_productos()


@app.post("/productos", status_code=status.HTTP_201_CREATED)
async def crear_producto(nuevo: ProductoNuevo):
    async with lock:
        productos = leer_productos()
        siguiente_id = max((p["id"] for p in productos), default=0) + 1
        producto = {"id": siguiente_id, **nuevo.model_dump()}
        productos.append(producto)
        escribir_productos(productos)
    return producto


@app.post("/productos/{producto_id}")
async def comprar_producto(producto_id: int, compra: Compra | None = None):
    """Compra protegida con Lock: descuenta stock en productos.csv y agrega UNA fila a ventas.csv."""
    global siguiente_id_venta
    cantidad = compra.cantidad if compra else 1
    try:
        async with lock:
            productos = leer_productos()
            for p in productos:
                if p["id"] == producto_id:
                    if p["cantidad"] < cantidad:
                        raise HTTPException(400, f"Stock insuficiente: quedan {p['cantidad']}")
                    if siguiente_id_venta is None:
                        siguiente_id_venta = await asyncio.to_thread(_calcular_siguiente_id)
                    p["cantidad"] -= cantidad
                    escribir_productos(productos)
                    registrar_venta(siguiente_id_venta, p, cantidad)
                    id_venta, siguiente_id_venta = siguiente_id_venta, siguiente_id_venta + 1
                    return {"mensaje": "Producto comprado", "id_venta": id_venta, "producto": p["nombre"],
                            "total": round(p["precio"] * cantidad, 2), "stock_restante": p["cantidad"]}
            raise HTTPException(404, "Producto no existe")
    except HTTPException:
        raise
    except Exception as error:
        log.exception("Error inesperado en la compra")
        raise HTTPException(500, f"Error interno: {error}")


@app.delete("/productos/{producto_id}")
async def eliminar_producto(producto_id: int):
    async with lock:
        productos = leer_productos()
        restantes = [p for p in productos if p["id"] != producto_id]
        if len(restantes) == len(productos):
            raise HTTPException(404, "Producto no existe")
        escribir_productos(restantes)
    return {"mensaje": f"Producto {producto_id} eliminado"}


# ====================================================================== analítica con Polars
@app.get("/api/analisis/mas-vendidos")
async def mas_vendidos(limite: int | None = Query(default=None, ge=1)):
    """Unidades e ingresos por producto, del más al menos vendido (Parquet + CSV)."""
    def construir(lf: pl.LazyFrame):
        q = (lf.group_by("producto")
               .agg(unidades=pl.col("cantidad").sum(), ingresos=pl.col("monto_total").sum().round(2))
               .sort(["unidades", "producto"], descending=[True, False]))
        if limite:
            q = q.head(limite)
        return q.collect().to_dicts()
    return await consultar(construir)


@app.get("/api/analisis/kpis")
async def kpis():
    """Tarjetas KPI calculadas sobre Parquet + CSV; las dos consultas corren en paralelo (collect_all)."""
    def construir(lf: pl.LazyFrame):
        totales = lf.select(
            ingresos_totales=pl.col("monto_total").sum(),
            total_transacciones=pl.len(),
            unidades_vendidas=pl.col("cantidad").sum(),
            ticket_promedio=pl.col("monto_total").mean(),
        )
        estrella = (lf.group_by("producto").agg(unidades=pl.col("cantidad").sum())
                      .sort(["unidades", "producto"], descending=[True, False]).head(1))
        t, e = pl.collect_all([totales, estrella])
        fila = t.row(0, named=True)
        historico = scan_historico()
        return {
            "producto_estrella": e["producto"][0] if e.height else None,
            "unidades_producto_estrella": int(e["unidades"][0]) if e.height else 0,
            "ingresos_totales": round(float(fila["ingresos_totales"] or 0), 2),
            "total_transacciones": int(fila["total_transacciones"]),
            "ticket_promedio": round(float(fila["ticket_promedio"] or 0), 2),
            "unidades_vendidas": int(fila["unidades_vendidas"] or 0),
            "ventas_en_parquet": int(historico.select(pl.len()).collect().item()) if historico is not None else 0,
            "ventas_en_csv": int(scan_turno().select(pl.len()).collect().item()),
        }
    return await consultar(construir)


@app.get("/api/analisis/ventas-por-fecha")
async def ventas_por_fecha():
    """Ingresos, unidades y transacciones por día (alimenta la gráfica de líneas)."""
    def construir(lf: pl.LazyFrame):
        return (lf.group_by(pl.col("fecha").dt.date().alias("dia"))
                  .agg(ingresos=pl.col("monto_total").sum().round(2), unidades=pl.col("cantidad").sum(),
                       transacciones=pl.len())
                  .sort("dia")
                  .select(pl.col("dia").dt.strftime("%Y-%m-%d").alias("fecha"), "ingresos", "unidades", "transacciones")
                  .collect().to_dicts())
    return await consultar(construir)


# ====================================================================== corte de caja (estado y disparo manual)
@app.get("/api/corte-de-caja")
async def estado_corte():
    job = scheduler.get_job("corte_de_caja") if scheduler else None
    proximo = job.next_run_time.strftime(FORMATO_FECHA) if job and job.next_run_time else None
    return {
        "programacion": f"cron '{CORTE_CRON}'" if CORTE_CRON else f"cada {CORTE_INTERVALO_MIN:g} min",
        "proximo_corte": proximo,
        "ultimo_corte": ultimo_corte,
    }


@app.post("/api/corte-de-caja")
async def corte_manual():
    """Ejecuta el mismo corte de caja de inmediato (útil para la demostración en clase)."""
    try:
        return await corte_de_caja(origen="manual")
    except Exception as error:
        log.exception("Error en el corte de caja")
        raise HTTPException(500, f"Error en el corte de caja: {error}")


# ====================================================================== frontend
@app.get("/", include_in_schema=False)
async def raiz():
    return RedirectResponse("/tienda/")


app.mount("/tienda", StaticFiles(directory=FRONTEND_DIR, html=True), name="tienda")

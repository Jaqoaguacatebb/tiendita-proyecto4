import asyncio
import hashlib
import importlib
import shutil
from pathlib import Path

import polars as pl
import pytest
from fastapi.testclient import TestClient

from backend.esquema import ENCABEZADOS_VENTAS, ESQUEMA_VENTAS
from generar_parquet import generar

DATA_ORIGINAL = Path(__file__).resolve().parent.parent / "data"
N_HISTORICO = 2000          # ventas simuladas en el Parquet de prueba


@pytest.fixture()
def entorno(tmp_path, monkeypatch):
    """Cada prueba trabaja con archivos temporales: productos reales + Parquet simulado + CSV vacío."""
    d = tmp_path / "data"
    d.mkdir()
    shutil.copy(DATA_ORIGINAL / "productos.csv", d / "productos.csv")
    (d / "ventas.csv").write_text(",".join(ENCABEZADOS_VENTAS) + "\n", encoding="utf-8")
    generar(N_HISTORICO, productos_csv=d / "productos.csv", salida=d / "ventas.parquet", semilla=1)
    monkeypatch.setenv("DATA_DIR", str(d))
    monkeypatch.setenv("CORTE_INTERVALO_MIN", "60")     # que el corte automático no dispare durante la prueba
    import backend.main as main
    importlib.reload(main)
    return main, d


@pytest.fixture()
def client(entorno):
    main, d = entorno
    with TestClient(main.app) as c:                    # `with` ejecuta el lifespan (arranca APScheduler)
        yield c, d


def md5(ruta):
    return hashlib.md5(Path(ruta).read_bytes()).hexdigest()


def lineas(ruta):
    return Path(ruta).read_text(encoding="utf-8").strip().splitlines()


# ------------------------------------------------------------------ Unidad 4.1: generador y esquema
def test_generador_crea_parquet_con_esquema_identico_al_csv(entorno):
    _, d = entorno
    parquet = pl.scan_parquet(d / "ventas.parquet")
    assert parquet.collect_schema().names() == ENCABEZADOS_VENTAS
    assert dict(parquet.collect_schema()) == ESQUEMA_VENTAS
    csv = pl.scan_csv(d / "ventas.csv", schema=ESQUEMA_VENTAS)
    assert parquet.collect_schema() == csv.collect_schema()


def test_generador_datos_coherentes(entorno):
    _, d = entorno
    df = pl.read_parquet(d / "ventas.parquet")
    productos = pl.read_csv(d / "productos.csv")
    assert df.height == N_HISTORICO and df["id_venta"].n_unique() == N_HISTORICO
    assert set(df["producto"]) <= set(productos["nombre"])
    precio_real = dict(zip(productos["nombre"], productos["precio"]))
    assert all(precio_real[p] == pr for p, pr in zip(df["producto"], df["precio"]))
    assert (df["monto_total"] == (df["precio"] * df["cantidad"]).round(2)).all()


# ------------------------------------------------------------------ Unidad 4.2: unión virtual con Polars
def test_kpis_leen_el_parquet(client):
    c, _ = client
    k = c.get("/api/analisis/kpis").json()
    assert k["total_transacciones"] == N_HISTORICO and k["ventas_en_parquet"] == N_HISTORICO
    assert k["ventas_en_csv"] == 0 and k["producto_estrella"] and k["ingresos_totales"] > 0


def test_compra_suma_uno_sin_duplicar_y_no_toca_el_parquet(client):
    c, d = client
    hash_antes = md5(d / "ventas.parquet")
    antes = c.get("/api/analisis/kpis").json()
    r = c.post("/productos/4")
    assert r.status_code == 200 and r.json()["id_venta"] == N_HISTORICO + 1
    despues = c.get("/api/analisis/kpis").json()
    assert despues["total_transacciones"] == antes["total_transacciones"] + 1
    assert despues["ingresos_totales"] == pytest.approx(antes["ingresos_totales"] + 400)
    assert despues["ventas_en_parquet"] == N_HISTORICO and despues["ventas_en_csv"] == 1
    assert md5(d / "ventas.parquet") == hash_antes          # el Parquet NO se reescribe en compras
    assert len(lineas(d / "ventas.csv")) == 2                # encabezado + 1 fila


def test_fila_nueva_en_csv_con_columnas_del_esquema(client):
    c, d = client
    c.post("/productos/6", json={"cantidad": 2})
    fila = lineas(d / "ventas.csv")[-1].split(",")
    assert lineas(d / "ventas.csv")[0] == ",".join(ENCABEZADOS_VENTAS)
    assert fila[0] == str(N_HISTORICO + 1) and fila[2] == "Sombras" and float(fila[5]) == 500


def test_mas_vendidos_y_series_suman_el_total(client):
    c, _ = client
    c.post("/productos/1")
    k = c.get("/api/analisis/kpis").json()
    mv = c.get("/api/analisis/mas-vendidos").json()
    assert [x["unidades"] for x in mv] == sorted((x["unidades"] for x in mv), reverse=True)
    assert sum(x["unidades"] for x in mv) == k["unidades_vendidas"]
    assert sum(x["ingresos"] for x in mv) == pytest.approx(k["ingresos_totales"], rel=1e-9)
    assert len(c.get("/api/analisis/mas-vendidos?limite=2").json()) == 2
    pf = c.get("/api/analisis/ventas-por-fecha").json()
    assert sum(x["transacciones"] for x in pf) == k["total_transacciones"]


# ------------------------------------------------------------------ Unidad 4.4: corte de caja
def test_corte_archiva_en_parquet_y_vacia_el_csv(client):
    c, d = client
    for pid in (1, 2, 3):
        c.post(f"/productos/{pid}")
    antes = c.get("/api/analisis/kpis").json()
    r = c.post("/api/corte-de-caja").json()
    assert r["ventas_archivadas"] == 3
    assert lineas(d / "ventas.csv") == [",".join(ENCABEZADOS_VENTAS)]           # solo encabezados
    assert pl.scan_parquet(d / "ventas.parquet").select(pl.len()).collect().item() == N_HISTORICO + 3
    despues = c.get("/api/analisis/kpis").json()
    assert despues["total_transacciones"] == antes["total_transacciones"]       # nada se pierde ni se duplica
    assert despues["ingresos_totales"] == pytest.approx(antes["ingresos_totales"])
    assert despues["ventas_en_csv"] == 0 and despues["ventas_en_parquet"] == N_HISTORICO + 3
    assert dict(pl.scan_parquet(d / "ventas.parquet").collect_schema()) == ESQUEMA_VENTAS


def test_corte_sin_ventas_nuevas_no_reescribe_nada(client):
    c, d = client
    hash_antes = md5(d / "ventas.parquet")
    assert c.post("/api/corte-de-caja").json()["ventas_archivadas"] == 0
    assert md5(d / "ventas.parquet") == hash_antes


def test_id_de_venta_sigue_consecutivo_despues_del_corte(client):
    c, _ = client
    assert c.post("/productos/1").json()["id_venta"] == N_HISTORICO + 1
    c.post("/api/corte-de-caja")
    assert c.post("/productos/1").json()["id_venta"] == N_HISTORICO + 2


def test_scheduler_arranca_en_el_lifespan(client):
    c, _ = client
    estado = c.get("/api/corte-de-caja").json()
    assert estado["proximo_corte"] is not None and "60" in estado["programacion"]
    c.post("/api/corte-de-caja")
    assert c.get("/api/corte-de-caja").json()["ultimo_corte"]["origen"] == "manual"


def test_sin_parquet_todo_funciona_y_el_primer_corte_lo_crea(entorno):
    main, d = entorno
    (d / "ventas.parquet").unlink()
    with TestClient(main.app) as c:
        assert c.get("/api/analisis/kpis").json()["total_transacciones"] == 0
        assert c.get("/api/analisis/mas-vendidos").json() == []
        assert c.get("/api/analisis/ventas-por-fecha").json() == []
        assert c.post("/productos/1").json()["id_venta"] == 1
        assert c.post("/api/corte-de-caja").json()["ventas_archivadas"] == 1
        assert (d / "ventas.parquet").exists()
        assert c.get("/api/analisis/kpis").json()["total_transacciones"] == 1


def test_compras_y_cortes_simultaneos_no_pierden_ni_duplican(entorno):
    """40 compras de un producto con stock 80 mezcladas con 4 cortes de caja a la vez."""
    import httpx
    main, d = entorno

    async def correr():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            tareas = [ac.post("/productos/5") for _ in range(40)] + [ac.post("/api/corte-de-caja") for _ in range(4)]
            resp = await asyncio.gather(*tareas)
            return resp, (await ac.get("/api/analisis/kpis")).json()

    resp, k = asyncio.run(correr())
    assert [r.status_code for r in resp].count(200) == 40 + 4
    assert k["total_transacciones"] == N_HISTORICO + 40 == k["ventas_en_parquet"] + k["ventas_en_csv"]
    ids = pl.concat([pl.scan_parquet(d / "ventas.parquet").select("id_venta"),
                     pl.scan_csv(d / "ventas.csv", schema=ESQUEMA_VENTAS).select("id_venta")]).collect()
    assert ids["id_venta"].n_unique() == ids.height == N_HISTORICO + 40


# ------------------------------------------------------------------ Unidades 1-3: se conserva lo anterior
def test_listar_crear_y_eliminar_productos(client):
    c, d = client
    assert len(c.get("/productos").json()) == 6
    r = c.post("/productos", json={"nombre": "Brillo labial", "precio": 80, "cantidad": 15})
    assert r.status_code == 201 and r.json()["id"] == 7
    assert any("Brillo labial" in linea for linea in lineas(d / "productos.csv"))
    assert c.delete("/productos/2").status_code == 200
    assert c.delete("/productos/2").status_code == 404
    assert len(lineas(d / "productos.csv")) == 7               # encabezado + 6 productos (6 + 1 nuevo - 1 eliminado)


def test_compra_descuenta_stock_en_productos_csv(client):
    c, d = client
    assert c.post("/productos/6", json={"cantidad": 2}).json()["stock_restante"] == 8
    assert "6,Sombras,250,8" in lineas(d / "productos.csv")


def test_errores_http(client):
    c, d = client
    assert c.post("/productos/6", json={"cantidad": 11}).status_code == 400
    assert c.post("/productos/99").status_code == 404
    assert c.post("/productos", json={"nombre": "", "precio": -1, "cantidad": 1}).status_code == 422
    assert len(lineas(d / "ventas.csv")) == 1                  # las compras fallidas no registran nada


def test_compras_concurrentes_no_pasan_del_stock(entorno):
    """25 compradores simultáneos de un producto con stock 10: solo 10 deben lograrlo."""
    import httpx
    main, d = entorno

    async def correr():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            return await asyncio.gather(*[ac.post("/productos/6") for _ in range(25)])

    codigos = [r.status_code for r in asyncio.run(correr())]
    assert codigos.count(200) == 10 and codigos.count(400) == 15
    assert "6,Sombras,250,0" in lineas(d / "productos.csv")
    assert len(lineas(d / "ventas.csv")) == 11

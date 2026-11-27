# Rubor & Co. — Tiendita 24/7 (Proyecto 4: Big Data con Polars, Parquet y Corte de Caja)

Proyecto integrador final de **Programación IV**. Es una tienda de maquillaje con servidor **FastAPI**, cliente web en **HTML/CSS/JS** y un dashboard con **Chart.js**. Guarda el inventario en un CSV, las compras nuevas en otro CSV y el **historial de millones de ventas en un archivo Parquet**, que se consulta con **Polars**. Mientras la tienda sigue vendiendo, un **corte de caja automático** archiva las ventas del turno en el histórico.

## Qué se implementó en cada unidad

| Unidad | Qué hace en el sistema final | Dónde está |
|---|---|---|
| **1. Arquitectura API y cliente web** | Servidor REST en FastAPI. El cliente (`frontend/`) llama a la API con `fetch()` asíncrono y actualiza tabla, KPIs y gráficas sin recargar la página. | `backend/main.py`, `frontend/` |
| **2. Concurrencia y tolerancia a fallas** | Validación con Pydantic. Errores HTTP **400** (stock insuficiente), **404** (producto inexistente), **422** (datos inválidos) y **500** (error interno). Un `asyncio.Lock()` evita condiciones de carrera al comprar, al consultar y al hacer el corte. | `backend/main.py` |
| **3. Persistencia y visualización** | Inventario en `data/productos.csv`, registro de compras en `data/ventas.csv` y tablero con **Chart.js** (barras, líneas y dona) y tarjetas KPI. | `data/`, `frontend/` |
| **4. Big Data y operación 24/7** | `generar_parquet.py` (NumPy + Polars) crea 1.5 millones de ventas y las exporta a `ventas.parquet`. Los endpoints leen **Parquet + CSV con Polars** (unión virtual en RAM). **APScheduler** hace el corte de caja sin detener la API. | `generar_parquet.py`, `backend/main.py` |

## Librerías requeridas

`fastapi`, `uvicorn`, `polars`, `numpy`, `apscheduler` (3.x) y `pydantic`. Todas están en `requirements.txt`. Para las pruebas: `pytest` y `httpx` (`requirements-dev.txt`). Se necesita **Python 3.10 o superior**.

## Cómo levantar la aplicación (paso a paso)

```bash
# 1. Crear un entorno e instalar las librerías
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 2. ANTES de iniciar el servidor: generar el histórico pesado (ventas.parquet)
python generar_parquet.py          # 1,500,000 ventas (tarda unos segundos)
#   opcional: python generar_parquet.py --registros 2000000

# 3. Iniciar el servidor
uvicorn backend.main:app --reload
```

Abre **http://127.0.0.1:8000/** (la API también sirve el cliente web). Documentación interactiva: http://127.0.0.1:8000/docs

> **Nota sobre el archivo pesado:** `data/ventas.parquet` no se sube al repositorio porque es un archivo grande que se puede regenerar. Por eso hay que ejecutar `python generar_parquet.py` antes de `uvicorn`. Si no existe, la API arranca igual y trabaja solo con `ventas.csv` hasta que se haga el primer corte de caja.

Para probar el corte de caja rápido en una demostración, cambia el intervalo (por defecto es cada 2 minutos):

```bash
# Linux / macOS
CORTE_INTERVALO_MIN=1 uvicorn backend.main:app --reload
# Windows (PowerShell)
$env:CORTE_INTERVALO_MIN=1; uvicorn backend.main:app --reload
# Corte diario a las 23:59 con expresión cron
CORTE_CRON="59 23 * * *" uvicorn backend.main:app
```

También se puede ejecutar el corte al instante con el botón **"Ejecutar corte ahora"** del dashboard.

## Archivos de datos

| Archivo | Contenido |
|---|---|
| `data/productos.csv` | Inventario: `id, nombre, precio, cantidad` |
| `data/ventas.csv` | **Plantilla**: solo encabezados. Guarda las compras del turno actual. |
| `data/ventas.parquet` | Histórico comprimido (se genera con `generar_parquet.py`) |

`ventas.csv` y `ventas.parquet` tienen **exactamente las mismas columnas y tipos**, definidos en un solo lugar (`backend/esquema.py`):

| Columna | Tipo |
|---|---|
| `id_venta` | Int64 |
| `fecha` | Datetime (µs) |
| `producto` | String |
| `precio` | Float64 |
| `cantidad` | Int64 |
| `monto_total` | Float64 |

## Endpoints

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/productos` | Catálogo (lee `productos.csv`) |
| POST | `/productos` | Crea un producto |
| POST | `/productos/{id}` | **Compra** bajo `Lock`: descuenta stock en `productos.csv` y agrega **solo una fila** al final de `ventas.csv`. Cuerpo opcional `{"cantidad": n}` |
| DELETE | `/productos/{id}` | Elimina un producto |
| GET | `/api/analisis/mas-vendidos` | Unidades e ingresos por producto (Polars sobre Parquet + CSV). Parámetro opcional `?limite=N` |
| GET | `/api/analisis/kpis` | Producto estrella, ingresos, transacciones, ticket promedio, ventas en Parquet y en CSV |
| GET | `/api/analisis/ventas-por-fecha` | Ingresos por día (gráfica de líneas) |
| GET | `/api/corte-de-caja` | Estado: programación, próximo y último corte |
| POST | `/api/corte-de-caja` | Ejecuta el corte de inmediato |

## Cómo funciona la operación Big Data

1. **Consulta (unión virtual):** cada `GET` crea un `pl.scan_parquet()` del histórico y un `pl.scan_csv()` del turno, los une con `pl.concat()` **solo en memoria** y Polars calcula en paralelo con todos los núcleos. No se copia ni se duplica nada en disco. Los resultados viajan al cliente como JSON (`.to_dicts()`), compatibles con Chart.js.
2. **Compra:** con el `Lock` tomado, se descuenta el stock y se agrega una fila a `ventas.csv`. **`ventas.parquet` no se reescribe en las compras.** Al recargar el dashboard, la nueva venta ya está en el total.
3. **Corte de caja (APScheduler):** un `AsyncIOScheduler` arranca dentro del `lifespan` de FastAPI. Cada intervalo, y bajo `async with lock:`, **(1)** lee `ventas.csv`, **(2)** lo fusiona con `ventas.parquet` y guarda el archivo actualizado (con reemplazo atómico) y **(3)** deja `ventas.csv` solo con los encabezados. La API sigue atendiendo clientes durante todo el proceso.

## Pruebas

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

16 pruebas automáticas, con archivos temporales (no tocan tus datos). Cubren: esquema idéntico CSV/Parquet, unión virtual sin duplicados, compra que suma exactamente 1, Parquet intacto en compras, corte de caja, arranque del scheduler y **compras y cortes simultáneos** sin pérdida ni duplicados.

## Estructura

```
.
├── backend/
│   ├── main.py            # API, Polars, corte de caja
│   └── esquema.py         # esquema único de ventas (CSV = Parquet)
├── data/
│   ├── productos.csv
│   └── ventas.csv         # plantilla (solo encabezados)
├── frontend/              # index.html, styles.css, app.js, vendor/chart.umd.js
├── generar_parquet.py     # genera ventas.parquet (NumPy + Polars)
├── tests/test_api.py
├── GUIA_DE_ESTUDIO.md     # preguntas y respuestas de repaso
├── requirements.txt
└── requirements-dev.txt
```

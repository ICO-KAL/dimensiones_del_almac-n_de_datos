# Sistema ETL y Carga de Data Warehouse

## Descripción

Este proyecto implementa un proceso ETL (Extract, Transform, Load) en Python para integrar datos desde múltiples fuentes, almacenarlos en staging y cargarlos en un Data Warehouse analítico en SQL Server.

Fuentes soportadas:

- Archivos CSV
- Base de datos relacional (SQL Server)
- API REST

El objetivo es asegurar calidad de datos, carga incremental y trazabilidad de cambios para análisis de negocio.

## Arquitectura general

El sistema separa responsabilidades por capas:

1. Extracción: obtiene datos desde CSV, SQL y API.
2. Staging: persiste datos crudos en tablas `Stg*` con metadatos de lote.
3. Transformación: limpia, estandariza y convierte tipos.
4. Carga dimensional y de hechos: inserta/actualiza en la base analítica.
5. Validación y reporte: verifica conteos y genera salida de ventas por cliente.

## Flujo del Data Warehouse

### Flujo funcional

`Fuentes (CSV / SQL / API) -> ETL Worker -> Staging (ProcesoETLDB) -> Capa Dimensional y Hechos (AnaliticaVentas) -> Consultas / Dashboard`

### Flujo técnico detallado

1. `Proceso.py` carga configuración y ejecuta `EtlWorkerService`.
2. Los extractores (`CsvExtractor`, `DatabaseExtractor`, `ApiExtractor`) extraen datasets.
3. `StagingDataLoader` guarda los registros en `StgCsvExtract`, `StgDbExtract`, `StgApiExtract`.
4. Se registran métricas por lote en `ExtractionAudit`.
5. `poblar_dimensiones()` procesa staging y carga dimensiones con control incremental.
6. `poblar_hechos()` construye y carga hechos respetando relaciones y llaves naturales.
7. `validar_carga()` verifica volumen cargado por tabla.
8. `reporte_ventas_por_cliente()` consulta resultados agregados.

### Diagrama de flujo DW

```mermaid
flowchart LR
        A[CSV] --> D[ETL Worker]
        B[SQL Server Operacional] --> D
        C[API REST] --> D

        D --> E[Staging - ProcesoETLDB]
        E --> F[Transformación y Reglas de Calidad]
        F --> G[Dimensiones - AnaliticaVentas]
        F --> H[Hechos - AnaliticaVentas]
        G --> I[Consultas Analíticas]
        H --> I
```

## Bases de datos utilizadas

- `ProcesoETLDB`: base operativa y staging.
- `AnaliticaVentas`: base analítica (Data Warehouse).

## Componentes principales

### `Proceso.py`

Punto de entrada del sistema. Orquesta la ejecución de extracción y carga analítica.

### `EtlWorkerService`

Gestiona la ejecución de extractores en paralelo y delega persistencia en staging.

### `CsvExtractor`

Extrae datos desde archivos CSV usando `pandas`.

### `DatabaseExtractor`

Ejecuta consultas SQL sobre la base operacional mediante `SQLAlchemy`.

### `ApiExtractor`

Consume endpoints REST para incorporar datos externos.

### `StagingDataLoader`

Inserta datos en tablas de staging y guarda métricas de extracción.

### `analitica_loader.py`

Implementa la carga de dimensiones y hechos en `AnaliticaVentas`, incluyendo:

- Incremental por watermark (`ETL_DimensionWatermark`)
- Limpieza y estandarización
- SCD Tipo 1 y SCD Tipo 2 para clientes

## Modelo de carga dimensional

### Dimensiones principales

- `DimClientes` (estado actual)
- `DimClientesSCD2` (historial: `StartDate`, `EndDate`, `IsCurrent`)
- `DimProductos`
- `DimFechas`
- `DimEstadosPedido`

### Hechos principales

- `FactPedidos`
- `FactDetallesPedido`
- `FactVentas`
- `FactFacturacion`

## Reglas ETL implementadas

- Carga incremental por `ExtractedAt`.
- Lookup por llave de negocio.
- Limpieza de nulos con valores por defecto (`Desconocido`, `N/A`).
- Estandarización de texto (por ejemplo, ciudad y país en mayúsculas).
- Conversión segura de tipos (`int`, `float`, `date`).
- Control de duplicados funcionales en hechos.

## Estructura del proyecto

```text
ProcesoEtl/
    Proceso.py
    config/
        settings.json
    src/
        core/
        extractors/
        services/
    csv/
    bs/
    analitica/
    staging/
```

## Requisitos

- Python 3.10+
- SQL Server
- ODBC Driver 17 for SQL Server

Dependencias principales:

- pandas
- SQLAlchemy
- pyodbc
- httpx

## Instalación y ejecución

```bash
pip install -r requirements.txt
python Proceso.py
```

## Validación de carga

Al finalizar el proceso, se imprime conteo de registros para:

- `DimClientes`
- `DimClientesSCD2`
- `DimProductos`
- `DimFechas`
- `DimEstadosPedido`
- `FactPedidos`
- `FactVentas`
- `FactDetallesPedido`
- `FactFacturacion`

## Notas técnicas

- Para lecturas con `pandas.read_sql` se utiliza `SQLAlchemy Engine`.
- Para operaciones DDL/DML directas se mantiene `pyodbc`.
- Esta combinación evita warnings de compatibilidad y mantiene control transaccional.

## Próximas mejoras sugeridas

- Migrar todas las dimensiones a surrogate key explícita.
- Fortalecer modelo estrella con llaves sustitutas de extremo a extremo.
- Incorporar pruebas automáticas de calidad de datos.
- Integrar orquestación programada (por ejemplo, Airflow o jobs de SQL Server).



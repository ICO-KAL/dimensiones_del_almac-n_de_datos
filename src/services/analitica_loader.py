import pandas as pd
import logging
import math
from datetime import datetime

logger = logging.getLogger("CargaAnalitica")
logging.basicConfig(level=logging.INFO)

SCD2_MAX_END_DATE = datetime(9999, 12, 31, 23, 59, 59)


def _normalize_text(value, default="Desconocido", uppercase=False):
    if pd.isna(value) or value is None:
        text = default
    else:
        text = str(value).strip()
        if not text:
            text = default
    return text.upper() if uppercase else text


def _to_int(value):
    if pd.isna(value) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_float(value, default=0.0):
    if pd.isna(value) or value is None:
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _ensure_dimension_schema(conn_analitica):
    # Tabla de control para incremental por entidad.
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.ETL_DimensionWatermark', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.ETL_DimensionWatermark (
                EntityName VARCHAR(120) NOT NULL PRIMARY KEY,
                LastExtractedAt DATETIME2 NULL,
                UpdatedAt DATETIME2 NOT NULL DEFAULT (SYSDATETIME())
            );
        END
        """
    )

    # Snapshot actual de clientes (SCD Tipo 1).
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.DimClientes', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.DimClientes (
                ClienteID INT NOT NULL PRIMARY KEY,
                Nombre NVARCHAR(100) NULL,
                Apellido NVARCHAR(100) NULL,
                Email NVARCHAR(200) NULL,
                Ciudad NVARCHAR(120) NULL,
                Pais NVARCHAR(120) NULL,
                LoadedAt DATETIME2 NOT NULL DEFAULT (SYSDATETIME())
            );
        END
        """
    )

    # Historial de clientes (SCD Tipo 2) con surrogate key.
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.DimClientesSCD2', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.DimClientesSCD2 (
                ClienteSK INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                ClienteID INT NOT NULL,
                Nombre NVARCHAR(100) NULL,
                Apellido NVARCHAR(100) NULL,
                Email NVARCHAR(200) NULL,
                Ciudad NVARCHAR(120) NULL,
                Pais NVARCHAR(120) NULL,
                StartDate DATETIME2 NOT NULL,
                EndDate DATETIME2 NOT NULL,
                IsCurrent BIT NOT NULL,
                LoadedAt DATETIME2 NOT NULL DEFAULT (SYSDATETIME())
            );

            CREATE INDEX IX_DimClientesSCD2_BK_Current
                ON dbo.DimClientesSCD2 (ClienteID, IsCurrent);
        END
        """
    )

    # Snapshot actual de productos (SCD Tipo 1).
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.DimProductos', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.DimProductos (
                ProductoID INT NOT NULL PRIMARY KEY,
                Nombre NVARCHAR(200) NULL,
                Categoria NVARCHAR(100) NULL,
                Precio DECIMAL(18,2) NULL,
                LoadedAt DATETIME2 NOT NULL DEFAULT (SYSDATETIME())
            );
        END
        """
    )

    # Dimensión fecha plana para análisis.
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.DimFechas', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.DimFechas (
                Fecha DATE NOT NULL PRIMARY KEY,
                Año INT NOT NULL,
                Mes INT NOT NULL,
                Dia INT NOT NULL,
                Trimestre INT NOT NULL,
                LoadedAt DATETIME2 NOT NULL DEFAULT (SYSDATETIME())
            );
        END
        """
    )

    # Estado de pedidos para dimensiones y hechos agregados.
    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.DimEstadosPedido', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.DimEstadosPedido (
                EstadoID INT NOT NULL PRIMARY KEY,
                Estado NVARCHAR(40) NOT NULL
            );
        END
        """
    )

    conn_analitica.execute(
        """
        IF OBJECT_ID('dbo.FactPedidos', 'U') IS NOT NULL
           AND COL_LENGTH('dbo.FactPedidos', 'OrderNaturalKey') IS NULL
        BEGIN
            EXEC('ALTER TABLE dbo.FactPedidos ADD OrderNaturalKey INT NULL;');
        END

        IF OBJECT_ID('dbo.FactPedidos', 'U') IS NOT NULL
           AND COL_LENGTH('dbo.FactPedidos', 'OrderNaturalKey') IS NOT NULL
           AND NOT EXISTS (
                SELECT 1
                FROM sys.indexes
                WHERE name = 'UX_FactPedidos_OrderNaturalKey'
                  AND object_id = OBJECT_ID('dbo.FactPedidos')
           )
        BEGIN
            EXEC('CREATE UNIQUE INDEX UX_FactPedidos_OrderNaturalKey
                  ON dbo.FactPedidos(OrderNaturalKey)
                  WHERE OrderNaturalKey IS NOT NULL;');
        END
        """
    )

    conn_analitica.execute(
        """
        MERGE dbo.DimEstadosPedido AS target
        USING (
            SELECT 0 AS EstadoID, N'UNKNOWN' AS Estado
            UNION ALL SELECT 1, N'PENDING'
            UNION ALL SELECT 2, N'SHIPPED'
            UNION ALL SELECT 3, N'DELIVERED'
            UNION ALL SELECT 4, N'CANCELLED'
        ) AS src
            ON target.EstadoID = src.EstadoID
        WHEN MATCHED THEN UPDATE SET Estado = src.Estado
        WHEN NOT MATCHED THEN
            INSERT (EstadoID, Estado) VALUES (src.EstadoID, src.Estado);
        """
    )


def _get_watermark(conn_analitica, entity_name):
    row = conn_analitica.execute(
        "SELECT LastExtractedAt FROM dbo.ETL_DimensionWatermark WHERE EntityName = ?",
        entity_name,
    ).fetchone()
    return row[0] if row else None


def _set_watermark(conn_analitica, entity_name, last_extracted_at):
    if last_extracted_at is None:
        return

    conn_analitica.execute(
        """
        MERGE dbo.ETL_DimensionWatermark AS target
        USING (SELECT ? AS EntityName, ? AS LastExtractedAt) AS src
            ON target.EntityName = src.EntityName
        WHEN MATCHED THEN
            UPDATE SET
                LastExtractedAt = src.LastExtractedAt,
                UpdatedAt = SYSDATETIME()
        WHEN NOT MATCHED THEN
            INSERT (EntityName, LastExtractedAt)
            VALUES (src.EntityName, src.LastExtractedAt);
        """,
        entity_name,
        last_extracted_at,
    )


def _records_equal_for_cliente(existing_row, incoming_row):
    return (
        _normalize_text(existing_row[0]) == _normalize_text(incoming_row["Nombre"]) and
        _normalize_text(existing_row[1]) == _normalize_text(incoming_row["Apellido"]) and
        _normalize_text(existing_row[2], default="N/A") == _normalize_text(incoming_row["Email"], default="N/A") and
        _normalize_text(existing_row[3], uppercase=True) == _normalize_text(incoming_row["Ciudad"], uppercase=True) and
        _normalize_text(existing_row[4], uppercase=True) == _normalize_text(incoming_row["Pais"], uppercase=True)
    )


def _to_date(value):
    if pd.isna(value) or value is None:
        return None
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.date()

def poblar_dimensiones(engine_staging, conn_analitica):

    _ensure_dimension_schema(conn_analitica)

    wm_customers = _get_watermark(conn_analitica, "customers")
    wm_products = _get_watermark(conn_analitica, "products")
    wm_orders = _get_watermark(conn_analitica, "orders")

    # DIM CLIENTES
    if wm_customers is not None:
        clientes = pd.read_sql(
            """
            WITH ranked AS (
                SELECT
                    JSON_VALUE(PayloadJson,'$.CustomerID') AS ClienteID,
                    JSON_VALUE(PayloadJson,'$.FirstName') AS Nombre,
                    JSON_VALUE(PayloadJson,'$.LastName') AS Apellido,
                    JSON_VALUE(PayloadJson,'$.Email') AS Email,
                    JSON_VALUE(PayloadJson,'$.City') AS Ciudad,
                    JSON_VALUE(PayloadJson,'$.Country') AS Pais,
                    ExtractedAt,
                    ROW_NUMBER() OVER (
                        PARTITION BY JSON_VALUE(PayloadJson,'$.CustomerID')
                        ORDER BY ExtractedAt DESC, StagingID DESC
                    ) AS rn
                FROM dbo.StgCsvExtract
                WHERE EntityName='customers'
                  AND ExtractedAt > ?
            )
            SELECT ClienteID, Nombre, Apellido, Email, Ciudad, Pais, ExtractedAt
            FROM ranked
            WHERE rn = 1
            """,
            engine_staging,
            params=(wm_customers,),
        )
    else:
        clientes = pd.read_sql(
            """
            WITH ranked AS (
                SELECT
                    JSON_VALUE(PayloadJson,'$.CustomerID') AS ClienteID,
                    JSON_VALUE(PayloadJson,'$.FirstName') AS Nombre,
                    JSON_VALUE(PayloadJson,'$.LastName') AS Apellido,
                    JSON_VALUE(PayloadJson,'$.Email') AS Email,
                    JSON_VALUE(PayloadJson,'$.City') AS Ciudad,
                    JSON_VALUE(PayloadJson,'$.Country') AS Pais,
                    ExtractedAt,
                    ROW_NUMBER() OVER (
                        PARTITION BY JSON_VALUE(PayloadJson,'$.CustomerID')
                        ORDER BY ExtractedAt DESC, StagingID DESC
                    ) AS rn
                FROM dbo.StgCsvExtract
                WHERE EntityName='customers'
            )
            SELECT ClienteID, Nombre, Apellido, Email, Ciudad, Pais, ExtractedAt
            FROM ranked
            WHERE rn = 1
            """,
            engine_staging,
        )

    logger.info(f"Clientes encontrados: {len(clientes)}")

    max_customer_extract = None

    for _, row in clientes.iterrows():

        try:

            cliente_id = _to_int(row.ClienteID)
            if cliente_id is None:
                continue

            nombre = _normalize_text(row.Nombre)
            apellido = _normalize_text(row.Apellido)
            email = _normalize_text(row.Email, default="N/A")
            ciudad = _normalize_text(row.Ciudad, uppercase=True)
            pais = _normalize_text(row.Pais, uppercase=True)

            if max_customer_extract is None or row.ExtractedAt > max_customer_extract:
                max_customer_extract = row.ExtractedAt

            # SCD Tipo 1: snapshot actual en DimClientes
            existing = conn_analitica.execute(
                "SELECT Nombre, Apellido, Email, Ciudad, Pais FROM dbo.DimClientes WHERE ClienteID = ?",
                cliente_id,
            ).fetchone()

            if existing is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.DimClientes
                    (ClienteID, Nombre, Apellido, Email, Ciudad, Pais)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    cliente_id,
                    nombre,
                    apellido,
                    email,
                    ciudad,
                    pais,
                )
            elif not _records_equal_for_cliente(existing, {
                "Nombre": nombre,
                "Apellido": apellido,
                "Email": email,
                "Ciudad": ciudad,
                "Pais": pais,
            }):
                conn_analitica.execute(
                    """
                    UPDATE dbo.DimClientes
                    SET Nombre = ?,
                        Apellido = ?,
                        Email = ?,
                        Ciudad = ?,
                        Pais = ?,
                        LoadedAt = SYSDATETIME()
                    WHERE ClienteID = ?
                    """,
                    nombre,
                    apellido,
                    email,
                    ciudad,
                    pais,
                    cliente_id,
                )

            # SCD Tipo 2: historial en DimClientesSCD2
            current_hist = conn_analitica.execute(
                """
                SELECT ClienteSK, Nombre, Apellido, Email, Ciudad, Pais
                FROM dbo.DimClientesSCD2
                WHERE ClienteID = ? AND IsCurrent = 1
                """,
                cliente_id,
            ).fetchone()

            incoming = {
                "Nombre": nombre,
                "Apellido": apellido,
                "Email": email,
                "Ciudad": ciudad,
                "Pais": pais,
            }

            if current_hist is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.DimClientesSCD2
                    (ClienteID, Nombre, Apellido, Email, Ciudad, Pais, StartDate, EndDate, IsCurrent)
                    VALUES (?, ?, ?, ?, ?, ?, SYSDATETIME(), ?, 1)
                    """,
                    cliente_id,
                    nombre,
                    apellido,
                    email,
                    ciudad,
                    pais,
                    SCD2_MAX_END_DATE,
                )
            elif not _records_equal_for_cliente(current_hist[1:], incoming):
                conn_analitica.execute(
                    """
                    UPDATE dbo.DimClientesSCD2
                    SET EndDate = SYSDATETIME(), IsCurrent = 0
                    WHERE ClienteSK = ?
                    """,
                    current_hist[0],
                )
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.DimClientesSCD2
                    (ClienteID, Nombre, Apellido, Email, Ciudad, Pais, StartDate, EndDate, IsCurrent)
                    VALUES (?, ?, ?, ?, ?, ?, SYSDATETIME(), ?, 1)
                    """,
                    cliente_id,
                    nombre,
                    apellido,
                    email,
                    ciudad,
                    pais,
                    SCD2_MAX_END_DATE,
                )

        except Exception as e:
            print("Error cliente:", e)

    conn_analitica.commit()
    _set_watermark(conn_analitica, "customers", max_customer_extract)
    conn_analitica.commit()


    # DIM PRODUCTOS
    if wm_products is not None:
        productos = pd.read_sql(
            """
            WITH ranked AS (
                SELECT
                    JSON_VALUE(PayloadJson,'$.ProductID') AS ProductoID,
                    JSON_VALUE(PayloadJson,'$.ProductName') AS Nombre,
                    JSON_VALUE(PayloadJson,'$.Category') AS Categoria,
                    JSON_VALUE(PayloadJson,'$.Price') AS Precio,
                    ExtractedAt,
                    ROW_NUMBER() OVER (
                        PARTITION BY JSON_VALUE(PayloadJson,'$.ProductID')
                        ORDER BY ExtractedAt DESC, StagingID DESC
                    ) AS rn
                FROM dbo.StgCsvExtract
                WHERE EntityName='products'
                  AND ExtractedAt > ?
            )
            SELECT ProductoID, Nombre, Categoria, Precio, ExtractedAt
            FROM ranked
            WHERE rn = 1
            """,
            engine_staging,
            params=(wm_products,),
        )
    else:
        productos = pd.read_sql(
            """
            WITH ranked AS (
                SELECT
                    JSON_VALUE(PayloadJson,'$.ProductID') AS ProductoID,
                    JSON_VALUE(PayloadJson,'$.ProductName') AS Nombre,
                    JSON_VALUE(PayloadJson,'$.Category') AS Categoria,
                    JSON_VALUE(PayloadJson,'$.Price') AS Precio,
                    ExtractedAt,
                    ROW_NUMBER() OVER (
                        PARTITION BY JSON_VALUE(PayloadJson,'$.ProductID')
                        ORDER BY ExtractedAt DESC, StagingID DESC
                    ) AS rn
                FROM dbo.StgCsvExtract
                WHERE EntityName='products'
            )
            SELECT ProductoID, Nombre, Categoria, Precio, ExtractedAt
            FROM ranked
            WHERE rn = 1
            """,
            engine_staging,
        )

    logger.info(f"Productos encontrados: {len(productos)}")

    max_product_extract = None

    for _, row in productos.iterrows():

        try:

            producto_id = _to_int(row.ProductoID)
            if producto_id is None:
                continue

            nombre = _normalize_text(row.Nombre)
            categoria = _normalize_text(row.Categoria)
            precio = _to_float(row.Precio, default=0.0)

            if max_product_extract is None or row.ExtractedAt > max_product_extract:
                max_product_extract = row.ExtractedAt

            # SCD Tipo 1 en producto: se actualiza el estado actual.
            existing_prod = conn_analitica.execute(
                "SELECT Nombre, Categoria, Precio FROM dbo.DimProductos WHERE ProductoID = ?",
                producto_id,
            ).fetchone()

            if existing_prod is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.DimProductos
                    (ProductoID, Nombre, Categoria, Precio)
                    VALUES (?, ?, ?, ?)
                    """,
                    producto_id,
                    nombre,
                    categoria,
                    precio,
                )
            else:
                same_product = (
                    _normalize_text(existing_prod[0]) == nombre and
                    _normalize_text(existing_prod[1]) == categoria and
                    float(existing_prod[2] or 0) == float(precio)
                )
                if not same_product:
                    conn_analitica.execute(
                        """
                        UPDATE dbo.DimProductos
                        SET Nombre = ?, Categoria = ?, Precio = ?, LoadedAt = SYSDATETIME()
                        WHERE ProductoID = ?
                        """,
                        nombre,
                        categoria,
                        precio,
                        producto_id,
                    )

        except Exception as e:
            print("Error producto:", e)

    conn_analitica.commit()
    _set_watermark(conn_analitica, "products", max_product_extract)
    conn_analitica.commit()


    # DIM FECHAS
    if wm_orders is not None:
        fechas = pd.read_sql(
            """
            SELECT DISTINCT
                JSON_VALUE(PayloadJson,'$.OrderDate') AS Fecha,
                ExtractedAt
            FROM dbo.StgCsvExtract
            WHERE EntityName='orders'
              AND ExtractedAt > ?
            """,
            engine_staging,
            params=(wm_orders,),
        )
    else:
        fechas = pd.read_sql(
            """
            SELECT DISTINCT
                JSON_VALUE(PayloadJson,'$.OrderDate') AS Fecha,
                ExtractedAt
            FROM dbo.StgCsvExtract
            WHERE EntityName='orders'
            """,
            engine_staging,
        )

    fechas["Fecha"] = pd.to_datetime(fechas["Fecha"], errors="coerce")

    fechas["Año"] = fechas["Fecha"].dt.year
    fechas["Mes"] = fechas["Fecha"].dt.month
    fechas["Dia"] = fechas["Fecha"].dt.day
    fechas["Trimestre"] = fechas["Fecha"].dt.quarter

    max_orders_extract = None

    for _, row in fechas.iterrows():

        try:

            if pd.isna(row.Fecha):
                continue

            if max_orders_extract is None or row.ExtractedAt > max_orders_extract:
                max_orders_extract = row.ExtractedAt

            conn_analitica.execute("""

            IF NOT EXISTS(
                SELECT 1 FROM dbo.DimFechas WHERE Fecha=?
            )

            INSERT INTO dbo.DimFechas
            (Fecha,Año,Mes,Dia,Trimestre)

            VALUES (?,?,?,?,?)

            """,

            row.Fecha,
            row.Fecha,
            int(row.Año),
            int(row.Mes),
            int(row.Dia),
            int(row.Trimestre)
            )

        except Exception as e:
            print("Error fecha:", e)

    conn_analitica.commit()
    _set_watermark(conn_analitica, "orders", max_orders_extract)
    conn_analitica.commit()

def poblar_hechos(engine_staging, conn_analitica):
    _ensure_dimension_schema(conn_analitica)

    estado_rows = conn_analitica.execute(
        "SELECT EstadoID, Estado FROM dbo.DimEstadosPedido"
    ).fetchall()
    estado_map = {str(r[1]).strip().upper(): int(r[0]) for r in estado_rows}

    pedidos = pd.read_sql(
        """
        WITH orders_base AS (
            SELECT
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderID') AS INT) AS OrderID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.CustomerID') AS INT) AS ClienteID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderDate') AS DATE) AS Fecha,
                JSON_VALUE(PayloadJson,'$.Status') AS Estado
            FROM dbo.StgCsvExtract
            WHERE EntityName='orders'
        ),
        details_base AS (
            SELECT
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderID') AS INT) AS OrderID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.TotalPrice') AS DECIMAL(18,2)) AS TotalPrice
            FROM dbo.StgCsvExtract
            WHERE EntityName='order_details'
        )
        SELECT
            o.OrderID,
            o.ClienteID,
            o.Fecha,
            o.Estado,
            ISNULL(SUM(d.TotalPrice), 0) AS Total
        FROM orders_base o
        LEFT JOIN details_base d ON d.OrderID = o.OrderID
        GROUP BY o.OrderID, o.ClienteID, o.Fecha, o.Estado
        """,
        engine_staging,
    )

    logger.info(f"Pedidos encontrados: {len(pedidos)}")

    for _, row in pedidos.iterrows():
        try:
            order_nk = _to_int(row.OrderID)
            cliente_id = _to_int(row.ClienteID)
            fecha = _to_date(row.Fecha)
            total = _to_float(row.Total, default=0.0)
            estado = _normalize_text(row.Estado, default="UNKNOWN", uppercase=True)
            estado_id = estado_map.get(estado, 0)

            if order_nk is None or cliente_id is None or fecha is None:
                continue

            exists = conn_analitica.execute(
                "SELECT PedidoID FROM dbo.FactPedidos WHERE OrderNaturalKey = ?",
                order_nk,
            ).fetchone()

            if exists is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.FactPedidos
                    (OrderNaturalKey, ClienteID, Fecha, EstadoID, Total)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    order_nk,
                    cliente_id,
                    fecha,
                    estado_id,
                    total,
                )
            else:
                conn_analitica.execute(
                    """
                    UPDATE dbo.FactPedidos
                    SET ClienteID = ?, Fecha = ?, EstadoID = ?, Total = ?
                    WHERE OrderNaturalKey = ?
                    """,
                    cliente_id,
                    fecha,
                    estado_id,
                    total,
                    order_nk,
                )
        except Exception as e:
            print("Error pedido:", e)

    conn_analitica.commit()

    pedido_map_rows = conn_analitica.execute(
        "SELECT PedidoID, OrderNaturalKey FROM dbo.FactPedidos WHERE OrderNaturalKey IS NOT NULL"
    ).fetchall()
    pedido_sk_by_order = {int(r[1]): int(r[0]) for r in pedido_map_rows}

    detalles = pd.read_sql(
        """
        SELECT
            TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderID') AS INT) AS OrderID,
            TRY_CAST(JSON_VALUE(PayloadJson,'$.ProductID') AS INT) AS ProductoID,
            TRY_CAST(JSON_VALUE(PayloadJson,'$.Quantity') AS INT) AS Cantidad,
            TRY_CAST(JSON_VALUE(PayloadJson,'$.TotalPrice') AS DECIMAL(18,2)) AS Total
        FROM dbo.StgCsvExtract
        WHERE EntityName='order_details'
        """,
        engine_staging,
    )

    logger.info(f"Detalles encontrados: {len(detalles)}")

    for _, row in detalles.iterrows():
        try:
            order_nk = _to_int(row.OrderID)
            producto_id = _to_int(row.ProductoID)
            cantidad = _to_int(row.Cantidad) or 0
            total = _to_float(row.Total, default=0.0)

            if order_nk is None or producto_id is None or cantidad <= 0:
                continue

            pedido_sk = pedido_sk_by_order.get(order_nk)
            if pedido_sk is None:
                continue

            precio_unitario = total / cantidad if cantidad > 0 else 0
            if math.isnan(precio_unitario):
                precio_unitario = 0

            existing = conn_analitica.execute(
                """
                SELECT 1
                FROM dbo.FactDetallesPedido
                WHERE PedidoID = ? AND ProductoID = ? AND Cantidad = ? AND Total = ?
                """,
                pedido_sk,
                producto_id,
                cantidad,
                total,
            ).fetchone()

            if existing is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.FactDetallesPedido
                    (PedidoID, ProductoID, Cantidad, PrecioUnitario, Total)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    pedido_sk,
                    producto_id,
                    cantidad,
                    precio_unitario,
                    total,
                )
        except Exception as e:
            print("Error detalle:", e)

    conn_analitica.commit()

    ventas = pd.read_sql(
        """
        WITH orders_base AS (
            SELECT
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderID') AS INT) AS OrderID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.CustomerID') AS INT) AS ClienteID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderDate') AS DATE) AS Fecha
            FROM dbo.StgCsvExtract
            WHERE EntityName='orders'
        ),
        details_base AS (
            SELECT
                TRY_CAST(JSON_VALUE(PayloadJson,'$.OrderID') AS INT) AS OrderID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.ProductID') AS INT) AS ProductoID,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.Quantity') AS INT) AS Cantidad,
                TRY_CAST(JSON_VALUE(PayloadJson,'$.TotalPrice') AS DECIMAL(18,2)) AS Total
            FROM dbo.StgCsvExtract
            WHERE EntityName='order_details'
        )
        SELECT
            o.Fecha,
            o.ClienteID,
            d.ProductoID,
            d.Cantidad,
            d.Total
        FROM details_base d
        INNER JOIN orders_base o ON o.OrderID = d.OrderID
        """,
        engine_staging,
    )

    logger.info(f"Ventas encontradas: {len(ventas)}")

    for _, row in ventas.iterrows():
        try:
            fecha = _to_date(row.Fecha)
            cliente_id = _to_int(row.ClienteID)
            producto_id = _to_int(row.ProductoID)
            cantidad = _to_int(row.Cantidad) or 0
            total = _to_float(row.Total, default=0.0)

            if fecha is None or cliente_id is None or producto_id is None:
                continue

            exists = conn_analitica.execute(
                """
                SELECT 1
                FROM dbo.FactVentas
                WHERE Fecha = ? AND ClienteID = ? AND ProductoID = ? AND Cantidad = ? AND Total = ?
                """,
                fecha,
                cliente_id,
                producto_id,
                cantidad,
                total,
            ).fetchone()

            if exists is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.FactVentas
                    (Fecha, ClienteID, ProductoID, Cantidad, Total)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    fecha,
                    cliente_id,
                    producto_id,
                    cantidad,
                    total,
                )
        except Exception as e:
            print("Error venta:", e)

    conn_analitica.commit()

    logger.info(f"Facturas encontradas: {len(pedidos)}")

    for _, row in pedidos.iterrows():
        try:
            order_nk = _to_int(row.OrderID)
            fecha = _to_date(row.Fecha)
            total = _to_float(row.Total, default=0.0)

            if order_nk is None or fecha is None:
                continue

            pedido_sk = pedido_sk_by_order.get(order_nk)
            if pedido_sk is None:
                continue

            exists = conn_analitica.execute(
                "SELECT 1 FROM dbo.FactFacturacion WHERE PedidoID = ?",
                pedido_sk,
            ).fetchone()

            if exists is None:
                conn_analitica.execute(
                    """
                    INSERT INTO dbo.FactFacturacion
                    (PedidoID, Fecha, Total)
                    VALUES (?, ?, ?)
                    """,
                    pedido_sk,
                    fecha,
                    total,
                )
        except Exception as e:
            print("Error factura:", e)

    conn_analitica.commit()


def validar_carga(conn_analitica):

    tablas = [
        "DimClientes",
        "DimClientesSCD2",
        "DimProductos",
        "DimFechas",
        "DimEstadosPedido",
        "FactPedidos",
        "FactVentas",
        "FactDetallesPedido",
        "FactFacturacion"
    ]

    for tabla in tablas:

        count = conn_analitica.execute(
            f"SELECT COUNT(*) FROM dbo.{tabla}"
        ).fetchone()[0]

        print(f"{tabla}: {count} registros")


def reporte_ventas_por_cliente(conn_analitica, engine_analitica=None):

    if engine_analitica is None:
        raise ValueError("engine_analitica es requerido para consultas pandas.read_sql")

    df = pd.read_sql("""

        SELECT
        dc.Nombre,
        dc.Apellido,
        SUM(fv.Total) AS TotalVentas

        FROM dbo.FactVentas fv

        JOIN dbo.DimClientes dc
        ON fv.ClienteID = dc.ClienteID

        GROUP BY dc.Nombre,dc.Apellido

        ORDER BY TotalVentas DESC

    """, engine_analitica)

    print("\n=== Ventas por Cliente ===\n")

    print(df)

def get_sqlalchemy_engine_from_pyodbc_conn(conn):

   # conn_str = conn.getinfo(pyodbc.SQL_DRIVER_NAME)

    raise NotImplementedError('Pasa la cadena de conexión original a sqlalchemy.create_engine')


# Export Business Data Portal

Portal web para exportar datos desde un Lakehouse de Fabric (tabla `export.fact_sales_flat`).

## Requisitos

- Python 3.11+
- [ODBC Driver 17 for SQL Server](https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server)
- Acceso al Lakehouse de Fabric con permisos de lectura

## Configuración

1. Copia el archivo de ejemplo y configura tus valores:

```bash
cp .env.example .env
```

2. Edita `.env` con los datos de tu Lakehouse:

```
FABRIC_SQL_ENDPOINT=<tu-sql-analytics-endpoint>.datawarehouse.fabric.microsoft.com
FABRIC_DATABASE=nombre-del-lakehouse
```

> El SQL endpoint lo encuentras en Fabric → Lakehouse → Settings → SQL analytics endpoint. El valor es un GUID largo (ej: `xxxxxxxx-xxxx.datawarehouse.fabric.microsoft.com`), no el nombre del workspace.

## Instalación

```bash
pip install -r requirements.txt
```

## Ejecución

```bash
uvicorn backend.main:app --reload --port 8000
```

Abre el navegador en: http://localhost:8000

## Autenticación

El portal usa `DefaultAzureCredential` de Azure Identity, que intenta autenticar en este orden:
1. Variables de entorno (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_CLIENT_SECRET`)
2. Azure CLI (`az login`)
3. Visual Studio Code
4. Managed Identity (si se despliega en Azure)

Para desarrollo local, asegúrate de estar autenticado con:
```bash
az login
```

## Funcionalidades

- Visualización de todos los datos de `export.fact_sales_flat`
- Selección/deselección de columnas individuales
- Seleccionar/deseleccionar todas las columnas
- Exportar a CSV con columnas seleccionadas
- Exportar a Excel con columnas seleccionadas
- Vista previa de las primeras 100 filas

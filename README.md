# Dimension Tables Framework

Framework basado en un notebook de Databricks para ingestar tablas maestras o dimensiones desde archivos Excel hacia tablas Delta.

El flujo lee una hoja de cálculo, normaliza los nombres de columnas, valida la clave primaria y aplica una estrategia de carga configurable:

- **SCD1**: conserva una sola versión por clave y actualiza los atributos existentes.
- **SCD2**: conserva el historial de cambios para las columnas configuradas.
- **REPLACE**: reemplaza por completo el contenido de la tabla destino.

## Contenido

- [Arquitectura del flujo](#arquitectura-del-flujo)
- [Tecnologías y dependencias](#tecnologías-y-dependencias)
- [Configuración](#configuración)
- [Estrategias de carga](#estrategias-de-carga)
- [Columna de auditoría](#columnas-de-auditoría)
- [Uso](#uso)
- [Validaciones](#validaciones)
- [Consideraciones](#consideraciones)
- [Licencia](#licencia)

## Arquitectura del flujo

El notebook [`Dim_table_create.ipynb`](./Dim_table_create.ipynb) ejecuta estos pasos:

1. Lee un archivo Excel desde una ruta de volumen de Databricks.
2. Selecciona la hoja configurada.
3. Obtiene los encabezados y elimina filas completamente vacías.
4. Normaliza los nombres de columnas:
   - elimina espacios externos;
   - convierte el texto a minúsculas;
   - reemplaza caracteres no alfanuméricos por guiones bajos;
   - elimina guiones bajos al comienzo y al final.
5. Convierte los datos de pandas a un DataFrame de Spark.
6. Valida las columnas obligatorias y la integridad de la clave primaria.
7. Agrega metadatos de auditoría.
8. Aplica la estrategia de carga seleccionada sobre una tabla Delta.

## Tecnologías y dependencias

El proyecto está pensado para ejecutarse en Databricks y utiliza:

- Python
- pandas
- openpyxl
- PySpark
- Databricks Delta Lake
- Databricks Volumes

Las librerías se importan desde el notebook:

```python
from openpyxl import load_workbook
import pandas as pd
import re
from pyspark.sql import functions as F
from datetime import datetime, timezone
from delta.tables import DeltaTable
```

Además, se requiere acceso a:

- un `SparkSession` disponible como `spark`;
- una tabla o catálogo destino accesible;
- el archivo Excel en una ruta visible por el entorno de Databricks.

## Configuración

Los parámetros principales se encuentran al inicio del notebook:

| Variable | Descripción | Ejemplo |
|---|---|---|
| `source_path` | Ruta del archivo Excel. | `/Volumes/main/landing/clientes.xlsx` |
| `sheet_name` | Nombre de la hoja que contiene los datos. | `Clientes` |
| `target_table` | Tabla Delta de destino con catálogo y esquema. | `catalog.dimensions.dim_clientes` |
| `primary_key` | Columna utilizada como clave de negocio. | `id_cliente` |
| `version_columns` | Columnas que generan una nueva versión en SCD2. | `["ciudad", "categoria"]` |
| `load_strategy` | Estrategia de carga: `SCD1`, `SCD2` o `REPLACE`. | `SCD2` |
| `process_operator` | Identificador del proceso u operador que ejecuta la carga. | `Databricks_Job` |

Ejemplo:

```python
source_path = "/Volumes/main/landing/clientes.xlsx"
sheet_name = "Clientes"

target_table = "catalog.dimensions.dim_clientes"

primary_key = "id_cliente"
version_columns = ["ciudad", "categoria"]

load_strategy = "SCD2"
process_operator = "Databricks_Job"
```

Los nombres de las columnas del Excel se normalizan automáticamente. Por ejemplo, `ID Cliente` se transforma en `id_cliente`.

## Estrategias de carga

### REPLACE

Sobrescribe por completo la tabla destino:

- crea la tabla si no existe;
- reemplaza su contenido si existe;
- permite modificar el esquema mediante `overwriteSchema=true`.

Es adecuada para dimensiones pequeñas o cargas completas sin necesidad de conservar historial.

### SCD1

Aplica un merge por la clave primaria:

- actualiza los registros existentes;
- inserta las claves nuevas;
- mantiene una sola fila actual por clave;
- no conserva versiones anteriores.

Se actualizarán las columnas de negocio distintas de la clave primaria, además de las columnas de auditoría de modificación.

### SCD2

Mantiene el historial de cambios basándose en `version_columns`.

Para cada clave:

- si no existe, se inserta como una nueva versión vigente;
- si existe y el hash de `version_columns` cambió, se cierra la versión actual y se inserta una nueva;
- si existe y el hash no cambió, se actualizan los atributos no versionables sin generar otra fila histórica.

Las columnas versionables se convierten a JSON y se calculan mediante SHA-256 para compararlas.

## Columnas de auditoría

Todas las estrategias agregan las siguientes columnas:

| Columna | Descripción |
|---|---|
| `_inserted_at` | Marca de tiempo UTC de inserción del registro cargado. |
| `_updated_at` | Marca de tiempo UTC de la última actualización. |
| `_process_date` | Fecha y hora del proceso de carga. |
| `_process_operator` | Operador o proceso que realizó la carga. |

Además, SCD2 agrega:

| Columna | Descripción |
|---|---|
| `_hash` | Hash SHA-256 de las columnas definidas en `version_columns`. |
| `_valid_from` | Inicio de vigencia de la versión. |
| `_valid_to` | Fin de vigencia de la versión. |
| `_is_current` | Indica si la fila corresponde a la versión vigente. |

En la creación inicial de SCD2, `_valid_to` utiliza `9999-12-31 23:59:59` y `_is_current` es `true`.

## Uso

1. Abra el proyecto en un workspace de Databricks.
2. Cree o seleccione un cluster con acceso a las librerías requeridas.
3. Configure `source_path`, `sheet_name`, `target_table`, `primary_key`, `version_columns`, `load_strategy` y `process_operator`.
4. Compruebe que el volumen de Databricks pueda leer el archivo Excel.
5. Ejecute las celdas del notebook en orden.
6. Revise el esquema detectado y los registros procesados en la salida del notebook.

Ejemplo de consulta de la versión actual de una dimensión SCD2:

```sql
SELECT *
FROM catalog.dimensions.dim_clientes
WHERE _is_current = true;
```

Ejemplo de consulta del historial de una clave:

```sql
SELECT *
FROM catalog.dimensions.dim_clientes
WHERE id_cliente = 123
ORDER BY _valid_from;
```

## Validaciones

Antes de escribir en la tabla destino, el notebook valida:

- que el archivo contenga al menos una fila;
- que no existan columnas duplicadas después de normalizar sus nombres;
- que `primary_key` exista en el DataFrame;
- que las `version_columns` existan cuando se usa SCD2;
- que la clave primaria no contenga valores `NULL`;
- que la clave primaria no esté duplicada en el archivo fuente.

Las columnas completamente vacías se representan temporalmente como texto para permitir la inferencia de Spark y luego se restauran como `NULL`.

## Consideraciones

- El archivo se abre con `openpyxl` en modo `read_only` y `data_only=true`.
- Los encabezados se toman de la primera fila de la hoja.
- `normalize_column` sólo conserva caracteres ASCII alfanuméricos durante la expresión regular.
- Spark infiere los tipos de datos a partir del DataFrame de pandas.
- La clave primaria debe ser única en el archivo fuente.
- SCD2 sólo detecta cambios en `version_columns`; los demás cambios de negocio actualizan la fila vigente.
- La fecha de cierre de una versión se obtiene con `current_timestamp()` al cerrar la versión.
- La estrategia debe ser exactamente `SCD1`, `SCD2` o `REPLACE`. Los demás valores no ejecutan una rama de carga.

## Licencia

Este proyecto se distribuye bajo la licencia MIT. Consulte el archivo [`LICENSE`](./LICENSE).

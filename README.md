# Data Pipeline & BI: Centro de Control Operativo y Cumplimiento SLA

Proyecto de **Ingenieria de Datos y Analitica Ejecutiva** que implementa un flujo ETL automatizado hacia un Data Warehouse dimensional (Esquema Estrella) en PostgreSQL con reglas de calidad de datos, auditoria inmutable y conexion analitica para Power BI.

## Arquitectura

```text
CSV / Fuentes Crudas -> Validacion Calidad (Python) -> Staging (stg) -> Esquema Estrella (dw) -> Power BI (DAX)
                                |
                                +-> Cuarentena y Trazabilidad (audit.etl_ejecuciones / etl_rechazos)
```

## Ejecucion Rapida

1. **Levantar PostgreSQL con Docker (crea automaticamente esquemas y tablas):**
   ```bash
   docker-compose up -d
   ```
2. **Instalar dependencias y generar datos sinteticos (10,000+ filas + anomalias de prueba):**
   ```bash
   pip install -r requirements.txt
   python src/generate_synthetic_data.py
   ```
3. **Ejecutar el pipeline ETL:**
   ```bash
   python src/etl_pipeline.py
   ```
4. **Conectar Power BI Desktop:**
   - Origen de datos: `PostgreSQL` -> Servidor `localhost:5432`, Base de datos `dw_operaciones`.
   - Seleccionar esquema `dw` (`fact_tickets` y dimensiones, o la vista consolidada `dw.vw_powerbi_tickets`) y `audit.etl_ejecuciones`.

-- ============================================================================
-- 01_create_schemas.sql
-- Arquitectura Data Warehouse (Star Schema) + Staging + Auditoria ETL
-- Autor: Hildebrando Gomez Erazo (github.com/icaro98007)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS audit;

-- 1. TABLA DE AUDITORIA DE EJECUCIONES ETL
CREATE TABLE IF NOT EXISTS audit.etl_ejecuciones (
    run_id SERIAL PRIMARY KEY,
    pipeline_nombre VARCHAR(100) NOT NULL,
    fecha_inicio TIMESTAMP NOT NULL DEFAULT NOW(),
    fecha_fin TIMESTAMP,
    registros_leidos INT DEFAULT 0,
    registros_insertados INT DEFAULT 0,
    registros_actualizados INT DEFAULT 0,
    registros_rechazados INT DEFAULT 0,
    estado_ejecucion VARCHAR(20) NOT NULL, -- RUNNING, SUCCESS, FAILED
    detalle_error TEXT
);

-- 2. TABLA DE RECHAZOS DE CALIDAD DE DATOS (QUARANTINE)
CREATE TABLE IF NOT EXISTS audit.etl_rechazos (
    rechazo_id SERIAL PRIMARY KEY,
    run_id INT REFERENCES audit.etl_ejecuciones(run_id),
    ticket_id VARCHAR(50),
    regla_fallida VARCHAR(100) NOT NULL,
    registro_crudo JSONB,
    fecha_registro TIMESTAMP DEFAULT NOW()
);

-- 3. CAPA STAGING (DATOS CRUDOS LIMPIOS)
CREATE TABLE IF NOT EXISTS stg.tickets_raw (
    ticket_id VARCHAR(30) PRIMARY KEY,
    fecha_creacion TIMESTAMP NOT NULL,
    fecha_cierre TIMESTAMP,
    canal VARCHAR(50) NOT NULL,
    macro_proceso VARCHAR(80) NOT NULL,
    subcategoria VARCHAR(80) NOT NULL,
    ciudad VARCHAR(50) NOT NULL,
    tipo_cliente VARCHAR(50) NOT NULL,
    codigo_agente VARCHAR(30) NOT NULL,
    nivel_soporte VARCHAR(30) NOT NULL,
    estado VARCHAR(20) NOT NULL,
    prioridad VARCHAR(15) NOT NULL,
    sla_objetivo_horas NUMERIC(6,2) NOT NULL,
    reabierto BOOLEAN DEFAULT FALSE,
    costo_operativo_cop NUMERIC(12,2) NOT NULL,
    fecha_carga TIMESTAMP DEFAULT NOW()
);

-- 4. DIMENSIONES DEL DATA WAREHOUSE (ESQUEMA ESTRELLA)
CREATE TABLE IF NOT EXISTS dw.dim_fecha (
    fecha_sk INT PRIMARY KEY, -- Formato YYYYMMDD
    fecha DATE NOT NULL UNIQUE,
    anio INT NOT NULL,
    trimestre INT NOT NULL,
    mes INT NOT NULL,
    nombre_mes VARCHAR(20) NOT NULL,
    semana_anio INT NOT NULL,
    dia_semana INT NOT NULL,
    nombre_dia VARCHAR(20) NOT NULL,
    es_fin_de_semana BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_canal (
    canal_sk SERIAL PRIMARY KEY,
    nombre_canal VARCHAR(50) NOT NULL UNIQUE,
    tipo_canal VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_categoria (
    categoria_sk SERIAL PRIMARY KEY,
    macro_proceso VARCHAR(80) NOT NULL,
    subcategoria VARCHAR(80) NOT NULL,
    UNIQUE (macro_proceso, subcategoria)
);

CREATE TABLE IF NOT EXISTS dw.dim_sede (
    sede_sk SERIAL PRIMARY KEY,
    ciudad VARCHAR(50) NOT NULL,
    tipo_cliente VARCHAR(50) NOT NULL,
    UNIQUE (ciudad, tipo_cliente)
);

CREATE TABLE IF NOT EXISTS dw.dim_agente (
    agente_sk SERIAL PRIMARY KEY,
    codigo_agente VARCHAR(30) NOT NULL UNIQUE,
    nivel_soporte VARCHAR(30) NOT NULL
);

-- 5. TABLA DE HECHOS CENTRAL (FACT_TICKETS)
CREATE TABLE IF NOT EXISTS dw.fact_tickets (
    ticket_sk SERIAL PRIMARY KEY,
    ticket_id VARCHAR(30) NOT NULL UNIQUE,
    fecha_creacion_sk INT NOT NULL REFERENCES dw.dim_fecha(fecha_sk),
    fecha_cierre_sk INT REFERENCES dw.dim_fecha(fecha_sk),
    canal_sk INT NOT NULL REFERENCES dw.dim_canal(canal_sk),
    categoria_sk INT NOT NULL REFERENCES dw.dim_categoria(categoria_sk),
    sede_sk INT NOT NULL REFERENCES dw.dim_sede(sede_sk),
    agente_sk INT NOT NULL REFERENCES dw.dim_agente(agente_sk),
    estado VARCHAR(20) NOT NULL,
    prioridad VARCHAR(15) NOT NULL,
    sla_objetivo_horas NUMERIC(6,2) NOT NULL,
    tiempo_resolucion_horas NUMERIC(8,2),
    cumple_sla BOOLEAN,
    reabierto BOOLEAN NOT NULL DEFAULT FALSE,
    costo_operativo_cop NUMERIC(12,2) NOT NULL,
    fecha_actualizacion TIMESTAMP DEFAULT NOW()
);

-- Indices para optimizar consultas analiticas y Power BI
CREATE INDEX IF NOT EXISTS idx_fact_fecha_creacion ON dw.fact_tickets(fecha_creacion_sk);
CREATE INDEX IF NOT EXISTS idx_fact_categoria ON dw.fact_tickets(categoria_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sede ON dw.fact_tickets(sede_sk);
CREATE INDEX IF NOT EXISTS idx_fact_estado ON dw.fact_tickets(estado);

-- 6. VISTA ANALITICA LISTA PARA POWER BI
CREATE OR REPLACE VIEW dw.vw_powerbi_tickets AS
SELECT
    f.ticket_id,
    fc.fecha AS fecha_creacion,
    fc.anio,
    fc.trimestre,
    fc.mes,
    fc.nombre_mes,
    fc.nombre_dia,
    fc.es_fin_de_semana,
    fci.fecha AS fecha_cierre,
    c.nombre_canal,
    c.tipo_canal,
    cat.macro_proceso,
    cat.subcategoria,
    s.ciudad,
    s.tipo_cliente,
    a.codigo_agente,
    a.nivel_soporte,
    f.estado,
    f.prioridad,
    f.sla_objetivo_horas,
    f.tiempo_resolucion_horas,
    f.cumple_sla,
    f.reabierto,
    f.costo_operativo_cop
FROM dw.fact_tickets f
JOIN dw.dim_fecha fc ON f.fecha_creacion_sk = fc.fecha_sk
LEFT JOIN dw.dim_fecha fci ON f.fecha_cierre_sk = fci.fecha_sk
JOIN dw.dim_canal c ON f.canal_sk = c.canal_sk
JOIN dw.dim_categoria cat ON f.categoria_sk = cat.categoria_sk
JOIN dw.dim_sede s ON f.sede_sk = s.sede_sk
JOIN dw.dim_agente a ON f.agente_sk = a.agente_sk;

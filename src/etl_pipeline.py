"""
etl_pipeline.py
Pipeline ETL completo con:
- Validacion de calidad de datos y cuarentena de rechazos
- Carga en Staging (stg.tickets_raw)
- Poblamiento automatico de dimensiones
- Upsert incremental en tabla de hechos (dw.fact_tickets)
- Trazabilidad completa en audit.etl_ejecuciones
"""

import csv
import json
import os
from datetime import datetime, timedelta
import psycopg2
from psycopg2.extras import execute_values

DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "dbname": os.getenv("PG_DB", "dw_operaciones"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres_dev_password")
}

ESTADOS_VALIDOS = {"Cerrado", "En Proceso", "Escalado", "Vencido"}
PRIORIDADES_VALIDAS = {"Critica", "Alta", "Media", "Baja"}


def validar_registro(row, ids_vistos):
    ticket_id = (row.get("ticket_id") or "").strip()
    if not ticket_id:
        return False, "TICKET_ID_NULO"
    if ticket_id in ids_vistos:
        return False, "TICKET_ID_DUPLICADO_EN_LOTE"

    canal = (row.get("canal") or "").strip()
    macro = (row.get("macro_proceso") or "").strip()
    ciudad = (row.get("ciudad") or "").strip()
    if not canal or not macro or not ciudad:
        return False, "DIMENSION_CRITICA_NULA"

    estado = (row.get("estado") or "").strip()
    prioridad = (row.get("prioridad") or "").strip()
    if estado not in ESTADOS_VALIDOS or prioridad not in PRIORIDADES_VALIDAS:
        return False, "ESTADO_O_PRIORIDAD_INVALIDA"

    try:
        f_creacion = datetime.strptime(row["fecha_creacion"], "%Y-%m-%d %H:%M:%S")
        f_cierre_raw = (row.get("fecha_cierre") or "").strip()
        f_cierre = datetime.strptime(f_cierre_raw, "%Y-%m-%d %H:%M:%S") if f_cierre_raw else None
        sla_horas = float(row["sla_objetivo_horas"])
        costo = float(row["costo_operativo_cop"])
    except (ValueError, KeyError):
        return False, "ERROR_PARSEO_TIPOS"

    if sla_horas <= 0 or costo < 0:
        return False, "METRICA_FUERA_DE_RANGO"

    if f_cierre and f_cierre < f_creacion:
        return False, "FECHA_CIERRE_MENOR_CREACION"

    if estado == "Cerrado" and f_cierre is None:
        return False, "CERRADO_SIN_FECHA_CIERRE"

    ids_vistos.add(ticket_id)
    return True, {
        "ticket_id": ticket_id,
        "fecha_creacion": f_creacion,
        "fecha_cierre": f_cierre,
        "canal": canal,
        "macro_proceso": macro,
        "subcategoria": row["subcategoria"].strip(),
        "ciudad": ciudad,
        "tipo_cliente": row["tipo_cliente"].strip(),
        "codigo_agente": row["codigo_agente"].strip(),
        "nivel_soporte": row["nivel_soporte"].strip(),
        "estado": estado,
        "prioridad": prioridad,
        "sla_objetivo_horas": sla_horas,
        "reabierto": row["reabierto"].strip().lower() == "true",
        "costo_operativo_cop": costo
    }


def poblar_dim_fecha(cur, fecha_min, fecha_max):
    meses = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio",
             "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"]
    dias = ["Lunes", "Martes", "Miercoles", "Jueves", "Viernes", "Sabado", "Domingo"]

    rows = []
    actual = fecha_min.date()
    fin = fecha_max.date()
    while actual <= fin:
        sk = int(actual.strftime("%Y%m%d"))
        trimestre = (actual.month - 1) // 3 + 1
        dia_sem = actual.weekday()
        rows.append((
            sk, actual, actual.year, trimestre, actual.month,
            meses[actual.month - 1], actual.isocalendar()[1],
            dia_sem + 1, dias[dia_sem], dia_sem >= 5
        ))
        actual += timedelta(days=1)

    execute_values(cur, """
        INSERT INTO dw.dim_fecha (
            fecha_sk, fecha, anio, trimestre, mes, nombre_mes,
            semana_anio, dia_semana, nombre_dia, es_fin_de_semana
        ) VALUES %s
        ON CONFLICT (fecha_sk) DO NOTHING;
    """, rows)


def run_etl(csv_path="data/tickets_raw.csv"):
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute("""
        INSERT INTO audit.etl_ejecuciones (pipeline_nombre, estado_ejecucion)
        VALUES ('etl_tickets_operativos', 'RUNNING') RETURNING run_id;
    """)
    run_id = cur.fetchone()[0]
    conn.commit()

    leidos = 0
    validos = []
    rechazos = []
    ids_vistos = set()

    try:
        with open(csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                leidos += 1
                es_valido, resultado = validar_registro(row, ids_vistos)
                if es_valido:
                    validos.append(resultado)
                else:
                    rechazos.append((run_id, row.get("ticket_id"), resultado, json.dumps(row)))

        if rechazos:
            execute_values(cur, """
                INSERT INTO audit.etl_rechazos (run_id, ticket_id, regla_fallida, registro_crudo)
                VALUES %s;
            """, rechazos)

        cur.execute("TRUNCATE TABLE stg.tickets_raw;")
        stg_rows = [(
            r["ticket_id"], r["fecha_creacion"], r["fecha_cierre"], r["canal"],
            r["macro_proceso"], r["subcategoria"], r["ciudad"], r["tipo_cliente"],
            r["codigo_agente"], r["nivel_soporte"], r["estado"], r["prioridad"],
            r["sla_objetivo_horas"], r["reabierto"], r["costo_operativo_cop"]
        ) for r in validos]

        execute_values(cur, """
            INSERT INTO stg.tickets_raw (
                ticket_id, fecha_creacion, fecha_cierre, canal, macro_proceso,
                subcategoria, ciudad, tipo_cliente, codigo_agente, nivel_soporte,
                estado, prioridad, sla_objetivo_horas, reabierto, costo_operativo_cop
            ) VALUES %s;
        """, stg_rows)

        fechas_todas = [r["fecha_creacion"] for r in validos] + [r["fecha_cierre"] for r in validos if r["fecha_cierre"]]
        if fechas_todas:
            poblar_dim_fecha(cur, min(fechas_todas), max(fechas_todas))

        cur.execute("""
            INSERT INTO dw.dim_canal (nombre_canal, tipo_canal)
            SELECT DISTINCT canal,
                   CASE WHEN canal IN ('WhatsApp', 'Correo', 'Portal Web') THEN 'Digital' ELSE 'Asistido' END
            FROM stg.tickets_raw
            ON CONFLICT (nombre_canal) DO NOTHING;

            INSERT INTO dw.dim_categoria (macro_proceso, subcategoria)
            SELECT DISTINCT macro_proceso, subcategoria FROM stg.tickets_raw
            ON CONFLICT (macro_proceso, subcategoria) DO NOTHING;

            INSERT INTO dw.dim_sede (ciudad, tipo_cliente)
            SELECT DISTINCT ciudad, tipo_cliente FROM stg.tickets_raw
            ON CONFLICT (ciudad, tipo_cliente) DO NOTHING;

            INSERT INTO dw.dim_agente (codigo_agente, nivel_soporte)
            SELECT DISTINCT codigo_agente, nivel_soporte FROM stg.tickets_raw
            ON CONFLICT (codigo_agente) DO UPDATE SET nivel_soporte = EXCLUDED.nivel_soporte;
        """)

        cur.execute("""
            INSERT INTO dw.fact_tickets (
                ticket_id, fecha_creacion_sk, fecha_cierre_sk, canal_sk, categoria_sk,
                sede_sk, agente_sk, estado, prioridad, sla_objetivo_horas,
                tiempo_resolucion_horas, cumple_sla, reabierto, costo_operativo_cop
            )
            SELECT
                s.ticket_id,
                TO_CHAR(s.fecha_creacion, 'YYYYMMDD')::INT,
                CASE WHEN s.fecha_cierre IS NOT NULL THEN TO_CHAR(s.fecha_cierre, 'YYYYMMDD')::INT ELSE NULL END,
                c.canal_sk,
                cat.categoria_sk,
                sed.sede_sk,
                agt.agente_sk,
                s.estado,
                s.prioridad,
                s.sla_objetivo_horas,
                CASE WHEN s.fecha_cierre IS NOT NULL
                     THEN ROUND(EXTRACT(EPOCH FROM (s.fecha_cierre - s.fecha_creacion)) / 3600.0, 2)
                     ELSE NULL END AS tiempo_resolucion_horas,
                CASE WHEN s.fecha_cierre IS NOT NULL
                     THEN (EXTRACT(EPOCH FROM (s.fecha_cierre - s.fecha_creacion)) / 3600.0) <= s.sla_objetivo_horas
                     ELSE NULL END AS cumple_sla,
                s.reabierto,
                s.costo_operativo_cop
            FROM stg.tickets_raw s
            JOIN dw.dim_canal c ON s.canal = c.nombre_canal
            JOIN dw.dim_categoria cat ON s.macro_proceso = cat.macro_proceso AND s.subcategoria = cat.subcategoria
            JOIN dw.dim_sede sed ON s.ciudad = sed.ciudad AND s.tipo_cliente = sed.tipo_cliente
            JOIN dw.dim_agente agt ON s.codigo_agente = agt.codigo_agente
            ON CONFLICT (ticket_id) DO UPDATE SET
                fecha_cierre_sk = EXCLUDED.fecha_cierre_sk,
                estado = EXCLUDED.estado,
                tiempo_resolucion_horas = EXCLUDED.tiempo_resolucion_horas,
                cumple_sla = EXCLUDED.cumple_sla,
                reabierto = EXCLUDED.reabierto,
                costo_operativo_cop = EXCLUDED.costo_operativo_cop,
                fecha_actualizacion = NOW();
        """)
        procesados = cur.rowcount

        cur.execute("""
            UPDATE audit.etl_ejecuciones
            SET fecha_fin = NOW(),
                registros_leidos = %s,
                registros_insertados = %s,
                registros_rechazados = %s,
                estado_ejecucion = 'SUCCESS'
            WHERE run_id = %s;
        """, (leidos, procesados, len(rechazos), run_id))

        conn.commit()
        print(f"ETL completado [run_id={run_id}]: Leidos={leidos} | Procesados={procesados} | Rechazados={len(rechazos)}")

    except Exception as e:
        conn.rollback()
        cur.execute("""
            UPDATE audit.etl_ejecuciones
            SET fecha_fin = NOW(),
                registros_leidos = %s,
                registros_rechazados = %s,
                estado_ejecucion = 'FAILED',
                detalle_error = %s
            WHERE run_id = %s;
        """, (leidos, len(rechazos), str(e), run_id))
        conn.commit()
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    run_etl()

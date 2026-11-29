"""
generate_synthetic_data.py
Genera un dataset sintetico realista de 10,000+ tickets operativos (BPO / Seguridad / PH)
incluyendo registros con anomalias controladas para validar las reglas de calidad del ETL.
"""

import csv
import random
from datetime import datetime, timedelta
import os

random.seed(42)

CANALES = ["WhatsApp", "Correo", "Portal Web", "Telefono", "Presencial"]
PROCESOS = {
    "Seguridad Electronica": ["Falla Camara IP", "Alarma Perimetral", "Control de Acceso", "Mantenimiento NVR"],
    "Soporte TI": ["Caida Red Local", "Error Aplicacion", "Acceso VPN", "Configuracion Correo"],
    "PQR Convivencia": ["Ruido / Mascotas", "Uso Zonas Comunes", "Facturacion / Cartera", "Parqueaderos"],
    "Habeas Data / ARCO": ["Solicitud Acceso Datos", "Supresion / Revocatoria", "Actualizacion Titular", "Consulta Videovigilancia"]
}
CIUDADES = ["Bogota", "San Gil", "Medellin", "Cali"]
TIPOS_CLIENTE = ["Residencial", "Corporativo", "BPO"]
PRIORIDADES = {
    "Critica": 4.0,
    "Alta": 12.0,
    "Media": 24.0,
    "Baja": 48.0
}
ESTADOS = ["Cerrado", "Cerrado", "Cerrado", "En Proceso", "Escalado", "Vencido"]
AGENTES = [(f"AGT-{i:03d}", "N1" if i <= 12 else ("N2" if i <= 18 else "Especialista")) for i in range(1, 22)]


def generar_dataset(output_file="data/tickets_raw.csv", n_registros=10000):
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    fecha_base = datetime(2025, 1, 1, 8, 0, 0)
    dias_rango = 680

    headers = [
        "ticket_id", "fecha_creacion", "fecha_cierre", "canal",
        "macro_proceso", "subcategoria", "ciudad", "tipo_cliente",
        "codigo_agente", "nivel_soporte", "estado", "prioridad",
        "sla_objetivo_horas", "reabierto", "costo_operativo_cop"
    ]

    registros = []
    for i in range(1, n_registros + 1):
        ticket_id = f"TCK-{202500000 + i}"
        creacion = fecha_base + timedelta(
            days=random.randint(0, dias_rango),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59)
        )

        macro = random.choice(list(PROCESOS.keys()))
        subcat = random.choice(PROCESOS[macro])
        canal = random.choice(CANALES)
        ciudad = random.choices(CIUDADES, weights=[0.55, 0.15, 0.18, 0.12])[0]
        tipo_cliente = random.choice(TIPOS_CLIENTE)
        agente, nivel = random.choice(AGENTES)
        prioridad = random.choices(list(PRIORIDADES.keys()), weights=[0.12, 0.28, 0.40, 0.20])[0]
        sla_horas = PRIORIDADES[prioridad]
        estado = random.choice(ESTADOS)

        if estado == "Cerrado":
            if random.random() < 0.82:
                duracion = round(random.uniform(0.5, sla_horas), 2)
            else:
                duracion = round(random.uniform(sla_horas + 0.5, sla_horas * 2.5), 2)
            cierre_str = (creacion + timedelta(hours=duracion)).strftime("%Y-%m-%d %H:%M:%S")
            reabierto = random.random() < 0.07
        else:
            cierre_str = ""
            reabierto = False

        costo_base = {"N1": 18000, "N2": 35000, "Especialista": 65000}[nivel]
        costo = round(costo_base * random.uniform(0.85, 1.45), 2)

        registros.append([
            ticket_id, creacion.strftime("%Y-%m-%d %H:%M:%S"), cierre_str, canal,
            macro, subcat, ciudad, tipo_cliente, agente, nivel,
            estado, prioridad, sla_horas, str(reabierto), costo
        ])

    # Inyectar registros sucios/anomalos para probar reglas de calidad ETL
    registros.extend(random.sample(registros, 50))
    for idx in range(10, 40):
        row = list(registros[idx])
        row[0] = f"TCK-ERR-DATE-{idx}"
        row[2] = "2024-01-01 00:00:00"
        row[10] = "Cerrado"
        registros.append(row)
    for idx in range(40, 70):
        row = list(registros[idx])
        row[0] = f"TCK-ERR-NULL-{idx}"
        row[3] = ""
        row[14] = -5000
        registros.append(row)

    random.shuffle(registros)

    with open(output_file, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(registros)

    print(f"Dataset generado en {output_file} con {len(registros)} filas (incluye anomalias de prueba).")


if __name__ == "__main__":
    generar_dataset()

"""
Lambda 1: construir-features
Lee entrada/clientes.csv, entrada/uso_mensual.json y entrada/tickets.csv,
calcula por cliente el vector que espera el modelo real (modelo_churn.py):
  uso_horas_mes, antiguedad_meses, tickets_soporte, engagement, plan
y lo escribe en procesado/features.json. Tambien pasa el "churn" real (si viene
en clientes.csv) para que lambda3 pueda calcular F1 contra la etiqueta conocida.

Variables de entorno esperadas:
  BUCKET_NAME   (ej. churn-datos-simon-colonia)
"""
import csv
import io
import json
import os
from datetime import date

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET_NAME"]


def _leer_csv(key):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    texto = obj["Body"].read().decode("utf-8")
    return list(csv.DictReader(io.StringIO(texto)))


def _leer_json(key):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def _antiguedad_meses(fecha_alta_str, hoy):
    y, m, d = (int(x) for x in fecha_alta_str.split("-"))
    meses = (hoy.year - y) * 12 + (hoy.month - m)
    if hoy.day < d:
        meses -= 1
    return max(meses, 0)


def lambda_handler(event, context):
    hoy = date.today()

    clientes = _leer_csv("entrada/clientes.csv")
    uso = _leer_json("entrada/uso_mensual.json")
    tickets = _leer_csv("entrada/tickets.csv")

    # uso_horas_mes = promedio de horas en el historial de consumo de cada cliente
    uso_por_cliente = {}
    for registro in uso:
        horas = [c["horas"] for c in registro.get("consumo", []) if c.get("horas") is not None]
        uso_por_cliente[registro["cliente_id"]] = (sum(horas) / len(horas)) if horas else None

    # tickets_soporte = conteo total de tickets por cliente
    conteo_tickets = {}
    for t in tickets:
        cid = t["cliente_id"]
        conteo_tickets[cid] = conteo_tickets.get(cid, 0) + 1

    features = {}
    for fila in clientes:
        cid = fila["cliente_id"]

        engagement_raw = fila.get("engagement", "")
        engagement = float(engagement_raw) if engagement_raw not in (None, "",) else None

        churn_raw = fila.get("churn", "")
        churn_real = int(churn_raw) if churn_raw not in (None, "") else None

        features[cid] = {
            "antiguedad_meses": _antiguedad_meses(fila["fecha_alta"], hoy),
            "uso_horas_mes": uso_por_cliente.get(cid),
            "tickets_soporte": conteo_tickets.get(cid, 0),
            "engagement": engagement,
            "plan": fila["plan"],
            "churn_real": churn_real,
        }

    s3.put_object(
        Bucket=BUCKET,
        Key="procesado/features.json",
        Body=json.dumps(features, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    return {"clientes_procesados": len(features)}

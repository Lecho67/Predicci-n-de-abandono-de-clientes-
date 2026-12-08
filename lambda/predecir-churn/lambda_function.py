"""
Lambda 3: predecir-churn
Lee procesado/features.json (de lambda1) y procesado/senal_texto.json (de
lambda2), aplica el modelo real de churn (embebido abajo, igual que
modelo_churn.pkl / modelo_churn.py -- NO MODIFICAR la formula), combina el
resultado con la señal de texto, escribe resultados/resultados.csv y
resultados/metricas_f1.json en S3, y guarda cada prediccion en la tabla
DynamoDB "predicciones".

Variables de entorno esperadas:
  BUCKET_NAME     (ej. churn-datos-simon-colonia)
  TABLA_PREDICCIONES (ej. predicciones)
"""
import csv
import io
import json
import math
import os
from decimal import Decimal

import boto3

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

BUCKET = os.environ["BUCKET_NAME"]
TABLA_PRED = os.environ["TABLA_PREDICCIONES"]
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN")  # opcional
tabla = dynamodb.Table(TABLA_PRED)

# ---------------------------------------------------------------------------
# Modelo real (copiado tal cual de modelo_churn.pkl) -- NO MODIFICAR
# ---------------------------------------------------------------------------
MODELO = {
    "version": "churn-lr-1.0",
    "planes": ["basico", "estandar", "premium"],
    "variables_numericas": ["uso_horas_mes", "antiguedad_meses", "tickets_soporte", "engagement"],
    "intercepto": -1.3434716721223443,
    "pesos": {
        "plan_basico": 0.16382886272600564,
        "plan_estandar": -1.8020234471959569,
        "plan_premium": 0.2947229123476099,
        "uso_horas_mes": -1.6634201534055537,
        "antiguedad_meses": -0.9442716605017942,
        "tickets_soporte": 0.6961841206481343,
        "engagement": -1.1380207418298893,
    },
    "media": {
        "uso_horas_mes": 34.64729618055556,
        "antiguedad_meses": 36.51182654402103,
        "tickets_soporte": 0.99125,
        "engagement": 0.58367375,
    },
    "desviacion": {
        "uso_horas_mes": 20.506938060432578,
        "antiguedad_meses": 20.69050026272619,
        "tickets_soporte": 1.1140796369649704,
        "engagement": 0.1651763067480851,
    },
    "mediana_imputacion": {
        "uso_horas_mes": 29.683333333333334,
        "antiguedad_meses": 36.02168199737188,
        "tickets_soporte": 1.0,
        "engagement": 0.593,
    },
    "umbral": 0.5,
}


def probabilidad_churn(modelo, cliente):
    if cliente["plan"] not in modelo["planes"]:
        raise ValueError(f"plan no reconocido: {cliente['plan']!r}; se espera uno de {modelo['planes']}")
    z = modelo["intercepto"] + modelo["pesos"]["plan_" + cliente["plan"]]
    for v in modelo["variables_numericas"]:
        x = cliente.get(v)
        if x is None or (isinstance(x, float) and math.isnan(x)):
            x = modelo["mediana_imputacion"][v]
        z += modelo["pesos"][v] * (float(x) - modelo["media"][v]) / modelo["desviacion"][v]
    return 1.0 / (1.0 + math.exp(-z))


def predecir(modelo, cliente):
    p = probabilidad_churn(modelo, cliente)
    return {"probabilidad_churn": p, "churn_predicho": int(p >= modelo["umbral"])}


def combinar_con_texto(prob_modelo, sentimiento_promedio, pct_tickets_negativos):
    """
    Ajusta la probabilidad del modelo (prob_modelo, fija, no se toca) con la
    señal de texto agregada por lambda2. Un sentimiento muy negativo o una alta
    proporción de tickets negativos empuja la probabilidad final hacia arriba.
    Devuelve la probabilidad combinada, acotada en [0, 1].
    """
    ajuste = max(0.0, -sentimiento_promedio) * 0.10 + pct_tickets_negativos * 0.05
    return min(1.0, prob_modelo + ajuste)


# ---------------------------------------------------------------------------


def _leer_json(key):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def lambda_handler(event, context):
    features = _leer_json("procesado/features.json")
    try:
        senal_texto = _leer_json("procesado/senal_texto.json")
    except s3.exceptions.NoSuchKey:
        senal_texto = {}

    filas = []
    etiquetas_reales = []
    etiquetas_predichas = []

    for cid, f in features.items():
        cliente = {
            "uso_horas_mes": f.get("uso_horas_mes"),
            "antiguedad_meses": f.get("antiguedad_meses"),
            "tickets_soporte": f.get("tickets_soporte"),
            "engagement": f.get("engagement"),
            "plan": f.get("plan"),
        }
        resultado = predecir(MODELO, cliente)
        prob_modelo = resultado["probabilidad_churn"]

        senal = senal_texto.get(cid, {})
        sentimiento = senal.get("sentimiento_promedio", 0.0)
        pct_neg = senal.get("pct_tickets_negativos", 0.0)

        prob_combinada = combinar_con_texto(prob_modelo, sentimiento, pct_neg)
        churn_predicho = int(prob_combinada >= MODELO["umbral"])
        riesgo = "alto" if churn_predicho == 1 else "bajo"

        fila = {
            "cliente_id": cid,
            "probabilidad_churn": round(prob_combinada, 4),
            "churn_predicho": churn_predicho,
            "riesgo": riesgo,
            "sentimiento_promedio": round(sentimiento, 4),
            "pct_tickets_negativos": round(pct_neg, 4),
            "churn_real": f.get("churn_real"),
        }
        filas.append(fila)

        if f.get("churn_real") is not None:
            etiquetas_reales.append(f["churn_real"])
            etiquetas_predichas.append(churn_predicho)

        tabla.put_item(Item={
            "cliente_id": cid,
            "riesgo": riesgo,
            "probabilidad_churn": Decimal(str(round(prob_combinada, 4))),
            "churn_predicho": churn_predicho,
            "sentimiento_promedio": Decimal(str(round(sentimiento, 4))),
        })

    # --- CSV de resultados ---
    buf = io.StringIO()
    campos = ["cliente_id", "probabilidad_churn", "churn_predicho", "riesgo",
              "sentimiento_promedio", "pct_tickets_negativos", "churn_real"]
    writer = csv.DictWriter(buf, fieldnames=campos)
    writer.writeheader()
    writer.writerows(filas)
    s3.put_object(Bucket=BUCKET, Key="resultados/resultados.csv",
                  Body=buf.getvalue().encode("utf-8"), ContentType="text/csv")

    # --- Metricas F1 contra churn_real (cuando existe) ---
    tp = sum(1 for r, p in zip(etiquetas_reales, etiquetas_predichas) if r == 1 and p == 1)
    fp = sum(1 for r, p in zip(etiquetas_reales, etiquetas_predichas) if r == 0 and p == 1)
    fn = sum(1 for r, p in zip(etiquetas_reales, etiquetas_predichas) if r == 1 and p == 0)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    aciertos = sum(1 for r, p in zip(etiquetas_reales, etiquetas_predichas) if r == p)
    accuracy = aciertos / len(etiquetas_reales) if etiquetas_reales else 0.0

    metricas = {
        "n_evaluados": len(etiquetas_reales),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "accuracy": round(accuracy, 4),
    }
    s3.put_object(Bucket=BUCKET, Key="resultados/metricas_f1.json",
                  Body=json.dumps(metricas, ensure_ascii=False, indent=2).encode("utf-8"),
                  ContentType="application/json")

    # --- Alerta SNS: clientes de riesgo alto detectados en esta ejecucion ---
    clientes_riesgo_alto = [f for f in filas if f["riesgo"] == "alto"]
    if SNS_TOPIC_ARN and clientes_riesgo_alto:
        top5 = sorted(clientes_riesgo_alto, key=lambda f: f["probabilidad_churn"], reverse=True)[:5]
        detalle = "\n".join(
            f"  - {f['cliente_id']}: {f['probabilidad_churn']*100:.1f}% probabilidad de churn"
            for f in top5
        )
        mensaje = (
            f"Pipeline de prediccion de churn ejecutado.\n\n"
            f"Clientes en riesgo ALTO: {len(clientes_riesgo_alto)} de {len(filas)} evaluados.\n\n"
            f"Top 5 de mayor riesgo:\n{detalle}\n\n"
            f"Metricas del modelo: F1={metricas['f1']}, accuracy={metricas['accuracy']}"
        )
        try:
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"Alerta churn: {len(clientes_riesgo_alto)} clientes en riesgo alto",
                Message=mensaje,
            )
        except Exception as e:
            print(f"No se pudo publicar en SNS: {e}")

    return {"clientes_predichos": len(filas), "metricas": metricas,
            "alerta_sns_enviada": bool(SNS_TOPIC_ARN and clientes_riesgo_alto)}

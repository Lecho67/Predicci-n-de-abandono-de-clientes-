"""
Lambda 2: analizar-tickets
Lee entrada/tickets.csv, clasifica el sentimiento de cada comentario con el
endpoint de SageMaker "sentimiento-es" (cacheando resultados en DynamoDB para
no reclasificar el mismo texto dos veces), agrega una señal de sentimiento por
cliente y la escribe en procesado/senal_texto.json.

Variables de entorno esperadas:
  BUCKET_NAME         (ej. churn-datos-simon-colonia)
  TABLA_CACHE         (ej. sentimiento_cache)
  ENDPOINT_SENTIMIENTO (ej. sentimiento-es)
"""
import csv
import hashlib
import io
import json
import os
import time
from decimal import Decimal

import boto3
from botocore.config import Config

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
smr = boto3.client("sagemaker-runtime", config=Config(read_timeout=70, retries={"max_attempts": 2}))

BUCKET = os.environ["BUCKET_NAME"]
TABLA_CACHE = os.environ["TABLA_CACHE"]
ENDPOINT = os.environ["ENDPOINT_SENTIMIENTO"]

tabla = dynamodb.Table(TABLA_CACHE)

LOTE = 16  # comentarios por llamada al endpoint (entre 8 y 16 recomendado)


def _hash(texto):
    return hashlib.sha256(texto.strip().encode("utf-8")).hexdigest()


def _leer_tickets():
    obj = s3.get_object(Bucket=BUCKET, Key="entrada/tickets.csv")
    texto = obj["Body"].read().decode("utf-8")
    return list(csv.DictReader(io.StringIO(texto)))


def _clasificar_lote(textos, intentos=3):
    for i in range(intentos):
        try:
            r = smr.invoke_endpoint(
                EndpointName=ENDPOINT,
                ContentType="application/json",
                Body=json.dumps({"inputs": textos}),
            )
            return json.loads(r["Body"].read())
        except Exception as e:
            if i == intentos - 1:
                raise RuntimeError(f"El endpoint no respondió tras {intentos} intentos: {e}")
            time.sleep(15)


def _puntaje(label, score):
    # positive -> +score, negative -> -score, neutral -> 0
    label = label.lower()
    if "pos" in label:
        return score
    if "neg" in label:
        return -score
    return 0.0


def lambda_handler(event, context):
    tickets = _leer_tickets()

    # 1) Deduplicar comentarios no vacíos y ver cuáles ya están en caché
    comentarios_por_hash = {}
    for t in tickets:
        comentario = (t.get("comentario") or "").strip()
        if comentario:
            comentarios_por_hash[_hash(comentario)] = comentario

    resultados_hash = {}  # hash -> {"label":..., "score":...}
    pendientes = []  # (hash, texto) sin caché

    for h, texto in comentarios_por_hash.items():
        item = tabla.get_item(Key={"comentario_hash": h}).get("Item")
        if item:
            resultados_hash[h] = {"label": item["label"], "score": float(item["score"])}
        else:
            pendientes.append((h, texto))

    # 2) Clasificar los pendientes en lotes y guardarlos en caché
    for i in range(0, len(pendientes), LOTE):
        lote = pendientes[i:i + LOTE]
        textos = [texto for _, texto in lote]
        predicciones = _clasificar_lote(textos)

        for (h, texto), pred in zip(lote, predicciones):
            label = pred["label"]
            score = float(pred["score"])
            resultados_hash[h] = {"label": label, "score": score}
            tabla.put_item(Item={
                "comentario_hash": h,
                "label": label,
                "score": Decimal(str(score)),
            })

    # 3) Agregar por cliente
    agregados = {}
    for t in tickets:
        cid = t["cliente_id"]
        comentario = (t.get("comentario") or "").strip()
        agregados.setdefault(cid, {"suma_puntaje": 0.0, "n_textos": 0, "n_negativos": 0, "n_tickets": 0})
        agregados[cid]["n_tickets"] += 1

        if comentario:
            h = _hash(comentario)
            r = resultados_hash.get(h)
            if r:
                agregados[cid]["suma_puntaje"] += _puntaje(r["label"], r["score"])
                agregados[cid]["n_textos"] += 1
                if "neg" in r["label"].lower():
                    agregados[cid]["n_negativos"] += 1

    senal_texto = {}
    for cid, a in agregados.items():
        n = a["n_textos"]
        senal_texto[cid] = {
            "sentimiento_promedio": (a["suma_puntaje"] / n) if n else 0.0,
            "pct_tickets_negativos": (a["n_negativos"] / n) if n else 0.0,
            "n_tickets": a["n_tickets"],
        }

    s3.put_object(
        Bucket=BUCKET,
        Key="procesado/senal_texto.json",
        Body=json.dumps(senal_texto, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    return {
        "clientes_con_senal": len(senal_texto),
        "comentarios_clasificados_nuevos": len(pendientes),
        "comentarios_desde_cache": len(comentarios_por_hash) - len(pendientes),
    }
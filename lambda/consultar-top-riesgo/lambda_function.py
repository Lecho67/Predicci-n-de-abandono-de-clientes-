"""
Lambda 4: consultar-top-riesgo
Expuesta vía API Gateway en GET /clientes/top-riesgo
Consulta el indice secundario global "riesgo-index" de la tabla "predicciones"
para traer los clientes marcados como riesgo "alto", los ordena por
probabilidad_churn descendente y devuelve el top N (parametro ?n=, default 20).

Variables de entorno esperadas:
  TABLA_PREDICCIONES  (ej. predicciones)
"""
import json
import os
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")
TABLA_PRED = os.environ["TABLA_PREDICCIONES"]
tabla = dynamodb.Table(TABLA_PRED)


def _a_numero(x):
    """Convierte Decimal (DynamoDB) a float/int nativos para poder serializar a JSON."""
    if isinstance(x, Decimal):
        return float(x) if x % 1 != 0 else int(x)
    return x


def lambda_handler(event, context):
    params = (event or {}).get("queryStringParameters") or {}
    try:
        n = int(params.get("n", 20))
    except (TypeError, ValueError):
        n = 20
    n = max(1, min(n, 1000))

    items = []
    resp = tabla.query(
        IndexName="riesgo-index",
        KeyConditionExpression=Key("riesgo").eq("alto"),
    )
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = tabla.query(
            IndexName="riesgo-index",
            KeyConditionExpression=Key("riesgo").eq("alto"),
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    items.sort(key=lambda it: float(it.get("probabilidad_churn", 0)), reverse=True)
    top = items[:n]

    resultado = [
        {k: _a_numero(v) for k, v in item.items()}
        for item in top
    ]

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps({
            "total_riesgo_alto": len(items),
            "top_n": len(resultado),
            "clientes": resultado,
        }, ensure_ascii=False),
    }

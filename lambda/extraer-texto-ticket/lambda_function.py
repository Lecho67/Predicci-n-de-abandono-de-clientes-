import json
import os

import boto3

textract = boto3.client("textract")
s3 = boto3.client("s3")

BUCKET = os.environ["BUCKET_NAME"]
PREFIJO_ENTRADA = os.environ.get("PREFIJO_ENTRADA", "entrada/tickets_escaneados/")
SALIDA_KEY = os.environ.get("SALIDA_KEY", "procesado/tickets_ocr.json")


def lambda_handler(event, context):
    # Si el evento trae una key específica (ej. invocado por S3 o manualmente), úsala.
    # Si no, procesamos todas las imágenes dentro del prefijo de tickets escaneados.
    keys = []
    if event and "key" in event:
        keys = [event["key"]]
    else:
        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIJO_ENTRADA)
        for obj in resp.get("Contents", []):
            if obj["Key"].lower().endswith((".png", ".jpg", ".jpeg")):
                keys.append(obj["Key"])

    resultados = []

    for key in keys:
        response = textract.detect_document_text(
            Document={"S3Object": {"Bucket": BUCKET, "Name": key}}
        )

        lineas = [
            block["Text"]
            for block in response.get("Blocks", [])
            if block["BlockType"] == "LINE"
        ]
        texto_completo = "\n".join(lineas)

        resultados.append({
            "archivo": key,
            "texto_extraido": texto_completo,
            "num_lineas": len(lineas),
        })

    s3.put_object(
        Bucket=BUCKET,
        Key=SALIDA_KEY,
        Body=json.dumps(resultados, ensure_ascii=False, indent=2).encode("utf-8"),
    )

    return {
        "archivos_procesados": len(resultados),
        "salida": f"s3://{BUCKET}/{SALIDA_KEY}",
        "resultados": resultados,
    }

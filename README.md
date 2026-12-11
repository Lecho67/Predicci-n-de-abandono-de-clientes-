# Predicción de churn con análisis de sentimiento — AWS Academy Learner Lab

Proyecto final del curso **Fundamentos de la Nube** — Maestría en Inteligencia Artificial y Ciencia de Datos, Universidad Autónoma de Occidente.

Integrantes: Miguel Angel Mendez Rodriguez, Simón Colonia Amador.

## Descripción

Solución serverless en AWS que predice el abandono (churn) de clientes de una plataforma de streaming, combinando:

- Variables de comportamiento del cliente (uso, antigüedad, tickets de soporte, engagement), procesadas por un modelo de regresión logística.
- Análisis de sentimiento de los comentarios de los tickets de soporte, mediante un endpoint serverless de Amazon SageMaker AI (modelo `twitter-xlm-roberta-base-sentiment`).

La predicción final combina ambas señales: la probabilidad del modelo de comportamiento se ajusta al alza cuando el sentimiento de los tickets del cliente es negativo.

## Arquitectura

![Diagrama de arquitectura](diagrama/diagrama_arquitectura.png)

**Flujo principal:**
1. Se suben `clientes.csv`, `uso_mensual.json`, `tickets.csv` y un archivo `_listo` a `entrada/` en S3.
2. S3 dispara un evento `ObjectCreated` sobre `_listo`, que EventBridge captura para iniciar la máquina de estados de Step Functions.
3. Step Functions ejecuta en paralelo `construir-features` (λ1) y `analizar-tickets` (λ2).
4. `analizar-tickets` invoca el endpoint de sentimiento en lotes, con caché en DynamoDB para evitar reprocesar comentarios ya analizados.
5. Al terminar ambas ramas, Step Functions invoca `predecir-churn` (λ3), que aplica el modelo de comportamiento y lo combina con la señal de texto.
6. Los resultados quedan en DynamoDB (tabla `predicciones`) y en S3 (`resultados/resultados.csv`, `resultados/metricas_f1.json`).
7. `consultar-top-riesgo` (λ4) expone, vía API Gateway, la consulta de los clientes de mayor riesgo.

**Extensiones:** alertas por Amazon SNS cuando un cliente supera el umbral de riesgo, extracción de texto con Amazon Textract para tickets que llegan como imagen escaneada, y una alarma de Amazon CloudWatch sobre la cola de ejecuciones fallidas.

## Funciones Lambda

| Función | Rol |
|---|---|
| `construir-features` | Calcula las variables de comportamiento del cliente |
| `analizar-tickets` | Analiza el sentimiento de los tickets en lotes, con caché en DynamoDB |
| `predecir-churn` | Aplica el modelo de churn y lo combina con la señal de texto |
| `consultar-top-riesgo` | Expone vía API Gateway la consulta de clientes de mayor riesgo |
| `extraer-texto-ticket` | Extrae texto de tickets escaneados con Amazon Textract |

## Resultados

| Predicción | F1 (clase churn) | Precisión | Recall |
|---|---|---|---|
| Modelo solo (umbral 0.5) | 0.6890 | 0.7675 | 0.6250 |
| Predicción final combinada | 0.7517 | 0.7267 | 0.7786 |

## Documento de entrega

El documento completo del proyecto (arquitectura, decisiones de diseño, resultados, costos y lecciones aprendidas) está en [`docs/Proyecto_Final_Equipo_Abandono_Cero_.docx`](docs/Proyecto_Final_Equipo_Abandono_Cero_.docx).

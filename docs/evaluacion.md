# Evaluación de reglas y modelo

Generado con `python -m entrenamiento.evaluar` sobre un histórico sintético independiente del de entrenamiento, al mismo ritmo de compra por tarjeta que el despliegue: 850074 transacciones, 12751 fraudulentas en 3886 incidentes. Parámetros: clientes=500, dias=2.0, tps_medio=4.92, semilla=2026, umbral_revision=0.3, umbral_bloqueo=0.6.

Cómo leerlo:

- **Por transacción** cuenta cada cargo fraudulento por separado: una prueba de tarjeta de 8 cargos de 0,50 a 3 € pesa 8 veces. **Por incidente** cuenta cada ataque una vez, y se da por detectado si al menos uno de sus cargos se marca. **En euros** pondera cada cargo por su importe.
- **Alerta** incluye REVISAR (en un banco, pedir una verificación extra) y BLOQUEADA; **solo BLOQUEADA** es lo que se para sin intervención.
- Las reglas se escribieron para los mismos patrones que inyecta el generador, así que su recall aquí es circular: mide que el código hace lo que dice, no cuánto fraude real detectaría.

## Comparativa: alerta (REVISAR o BLOQUEADA)

| estrategia | alertas | verdaderos_positivos | falsos_positivos | precision | recall_transacciones | recall_incidentes | recall_euros | legitimas_afectadas_pct |
|---|---|---|---|---|---|---|---|---|
| Solo reglas | 7288 | 7288 | 0 | 1.000 | 0.572 | 0.993 | 0.996 | 0.000 |
| Solo modelo | 9718 | 5726 | 3992 | 0.589 | 0.449 | 0.341 | 0.117 | 0.477 |
| Reglas y modelo | 13441 | 9449 | 3992 | 0.703 | 0.741 | 0.999 | 0.998 | 0.477 |

## Comparativa: solo BLOQUEADA

| estrategia | alertas | verdaderos_positivos | falsos_positivos | precision | recall_transacciones | recall_incidentes | recall_euros | legitimas_afectadas_pct |
|---|---|---|---|---|---|---|---|---|
| Solo reglas | 4997 | 4997 | 0 | 1.000 | 0.392 | 0.649 | 0.137 | 0.000 |
| Solo modelo | 2532 | 1566 | 966 | 0.618 | 0.123 | 0.088 | 0.017 | 0.115 |
| Reglas y modelo | 7365 | 6399 | 966 | 0.869 | 0.502 | 0.685 | 0.238 | 0.115 |

## Recall por patrón de fraude, por incidente

| patron | incidentes | transacciones | solo_reglas_alerta | solo_reglas_bloqueo | solo_modelo_alerta | solo_modelo_bloqueo | reglas_y_modelo_alerta | reglas_y_modelo_bloqueo |
|---|---|---|---|---|---|---|---|---|
| importe_desproporcionado | 1272 | 1272 | 1.000 | 0.000 | 0.086 | 0.010 | 1.000 | 0.086 |
| madrugada_inusual | 60 | 60 | 1.000 | 0.000 | 0.367 | 0.017 | 1.000 | 0.367 |
| prueba_tarjeta | 1262 | 10127 | 0.978 | 0.974 | 0.887 | 0.259 | 0.997 | 0.981 |
| viaje_imposible | 1292 | 1292 | 1.000 | 1.000 | 0.059 | 0.002 | 1.000 | 1.000 |

## Umbral del modelo

![Curva de precisión y recall del modelo](curva_precision_recall.svg)

Solo modelo, alerta si la puntuación llega al umbral. Los umbrales por defecto son 0.3 para revisar y 0.6 para bloquear.

| umbral | alertas | verdaderos_positivos | falsos_positivos | precision | recall_transacciones | recall_incidentes | recall_euros | legitimas_afectadas_pct |
|---|---|---|---|---|---|---|---|---|
| 0.100 | 31128 | 9722 | 21406 | 0.312 | 0.762 | 0.497 | 0.256 | 2.556 |
| 0.200 | 17122 | 8672 | 8450 | 0.506 | 0.680 | 0.418 | 0.165 | 1.009 |
| 0.300 | 9718 | 5726 | 3992 | 0.589 | 0.449 | 0.341 | 0.117 | 0.477 |
| 0.400 | 5640 | 3481 | 2159 | 0.617 | 0.273 | 0.235 | 0.064 | 0.258 |
| 0.500 | 3823 | 2377 | 1446 | 0.622 | 0.186 | 0.141 | 0.040 | 0.173 |
| 0.600 | 2532 | 1566 | 966 | 0.618 | 0.123 | 0.088 | 0.017 | 0.115 |
| 0.700 | 1098 | 668 | 430 | 0.608 | 0.052 | 0.057 | 0.002 | 0.051 |
| 0.800 | 163 | 78 | 85 | 0.479 | 0.006 | 0.017 | 0.000 | 0.010 |
| 0.900 | 3 | 2 | 1 | 0.667 | 0.000 | 0.001 | 0.000 | 0.000 |

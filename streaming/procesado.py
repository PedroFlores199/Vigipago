from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import pandas as pd
from pymongo import UpdateOne
from pymongo.collection import Collection

from comun.alertas import ESTADO_PENDIENTE
from comun.esquema import cargar_esquema
from comun.features import calcular_features
from comun.tiempo import a_utc, ahora_utc, desde_iso
from streaming.enriquecimiento.perfiles import CachePerfiles
from streaming.modelo.predictor import Predictor
from streaming.reglas.motor import APROBADA, BLOQUEADA, decidir, evaluar_reglas

CAMPOS_TRANSACCION: tuple[str, ...] = tuple(cargar_esquema()["properties"])
CAMPOS_DECIMALES = frozenset(
    campo
    for campo, definicion in cargar_esquema()["properties"].items()
    if definicion["type"] == "number"
)
COLUMNAS_DECISION = [
    "id_transaccion",
    "tarjeta_id",
    "cliente_id",
    "fecha_hora",
    "decision",
    "motivos",
    "puntuacion",
    "latencia_ms",
    "decidido_en",
]


@dataclass
class ContextoProcesado:
    estado: object
    perfiles: CachePerfiles
    predictor: Predictor
    alertas: Collection
    umbral_revision: float
    umbral_bloqueo: float
    reloj: Callable[[], datetime] = ahora_utc


def transaccion_desde_fila(fila: dict) -> dict:
    return {
        campo: float(fila[campo]) if campo in CAMPOS_DECIMALES else str(fila[campo])
        for campo in CAMPOS_TRANSACCION
    }


def _a_fecha_utc(valor) -> datetime:
    return a_utc(pd.Timestamp(valor).to_pydatetime())


def _sin_zona(valor: datetime) -> datetime:
    return a_utc(valor).replace(tzinfo=None)


def construir_alerta(
    transaccion: dict,
    fecha: datetime,
    perfil: dict | None,
    features: dict,
    resultados: list,
    decision,
    puntuacion: float,
    latencia_ms: float,
    decidido_en: datetime,
) -> dict:
    return {
        "_id": transaccion["id_transaccion"],
        "transaccion": {**transaccion, "fecha_hora": fecha},
        "cliente_id": transaccion["cliente_id"],
        "tarjeta_id": transaccion["tarjeta_id"],
        "fecha": fecha,
        "decision": decision.decision,
        "motivos": list(decision.motivos),
        "detalle_reglas": [resultado.como_dict() for resultado in resultados],
        "puntuacion_modelo": round(puntuacion, 4),
        "features": features,
        "perfil_cliente": perfil,
        "estado": ESTADO_PENDIENTE,
        "latencia_ms": round(latencia_ms, 1),
        "procesado_en": decidido_en,
    }


def rondas_por_tarjeta(transacciones: list[dict]) -> list[list[int]]:
    rondas: list[list[int]] = []
    vistas: dict[str, int] = defaultdict(int)
    for indice, transaccion in enumerate(transacciones):
        ronda = vistas[transaccion["tarjeta_id"]]
        vistas[transaccion["tarjeta_id"]] += 1
        if ronda == len(rondas):
            rondas.append([])
        rondas[ronda].append(indice)
    return rondas


def procesar_lote(lote: pd.DataFrame, contexto: ContextoProcesado) -> pd.DataFrame:
    if lote.empty:
        return pd.DataFrame(columns=COLUMNAS_DECISION)

    filas = lote.to_dict("records")
    transacciones = [transaccion_desde_fila(fila) for fila in filas]
    perfiles = contexto.perfiles.obtener_varios({t["cliente_id"] for t in transacciones})
    evaluaciones: list[tuple] = [()] * len(filas)
    for ronda in rondas_por_tarjeta(transacciones):
        parciales = []
        for indice in ronda:
            transaccion = transacciones[indice]
            fecha = desde_iso(transaccion["fecha_hora"])
            estado = contexto.estado.leer(
                transaccion["tarjeta_id"], fecha, transaccion["id_transaccion"]
            )
            perfil = perfiles.get(transaccion["cliente_id"])
            features = calcular_features(transaccion, estado, perfil)
            parciales.append(
                (indice, fecha, perfil, features, evaluar_reglas(transaccion, features, perfil))
            )
        puntuaciones = contexto.predictor.puntuar([parcial[3] for parcial in parciales])
        for (indice, fecha, perfil, features, resultados), puntuacion in zip(
            parciales, puntuaciones, strict=True
        ):
            decision = decidir(
                resultados, puntuacion, contexto.umbral_revision, contexto.umbral_bloqueo
            )
            contexto.estado.registrar(
                transacciones[indice], bloqueada=decision.decision == BLOQUEADA
            )
            recibido = _a_fecha_utc(filas[indice]["kafka_ts"])
            evaluaciones[indice] = (
                fecha,
                perfil,
                features,
                resultados,
                puntuacion,
                decision,
                recibido,
            )

    decidido_en = contexto.reloj()
    salida = []
    operaciones = []
    for transaccion, (fecha, perfil, features, resultados, puntuacion, decision, recibido) in zip(
        transacciones, evaluaciones, strict=True
    ):
        latencia_ms = max(0.0, (decidido_en - recibido).total_seconds() * 1000)
        if decision.decision != APROBADA:
            alerta = construir_alerta(
                transaccion,
                fecha,
                perfil,
                features,
                resultados,
                decision,
                puntuacion,
                latencia_ms,
                decidido_en,
            )
            operaciones.append(
                UpdateOne({"_id": alerta["_id"]}, {"$setOnInsert": alerta}, upsert=True)
            )
        salida.append(
            {
                "id_transaccion": transaccion["id_transaccion"],
                "tarjeta_id": transaccion["tarjeta_id"],
                "cliente_id": transaccion["cliente_id"],
                "fecha_hora": _sin_zona(fecha),
                "decision": decision.decision,
                "motivos": list(decision.motivos),
                "puntuacion": float(puntuacion),
                "latencia_ms": float(latencia_ms),
                "decidido_en": _sin_zona(decidido_en),
            }
        )
    if operaciones:
        contexto.alertas.bulk_write(operaciones, ordered=False)
    return pd.DataFrame(salida, columns=COLUMNAS_DECISION)

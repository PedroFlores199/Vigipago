import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fakeredis
import mongomock
import pandas as pd
import pytest
from pyspark.sql import functions as F

from comun.esquema import cargar_esquema
from comun.tiempo import a_iso
from generador.perfiles import generar_perfil
from streaming.enriquecimiento.estado_tarjetas import (
    EstadoTarjetasRedis,
    clave_bloqueadas,
    clave_historial,
)
from streaming.enriquecimiento.perfiles import CachePerfiles
from streaming.flujos import compras_por_ventana, parsear, separar
from streaming.procesado import ContextoProcesado, procesar_lote

pytestmark = pytest.mark.spark

ESQUEMA = cargar_esquema()
INICIO = datetime(2026, 10, 27, 10, 0, tzinfo=UTC)
PERFIL = generar_perfil(1)
TARJETA = PERFIL["tarjetas"][0]["tarjeta_id"]
BARCELONA = {"ciudad": "Barcelona", "lat": 41.3874, "lon": 2.1686}
A_CORUNA = {"ciudad": "A Coruña", "lat": 43.3623, "lon": -8.4115}


class PredictorNulo:
    def puntuar(self, features: list[dict]) -> list[float]:
        return [0.0] * len(features)


def transaccion(fecha: datetime, tarjeta_id: str = TARJETA, **cambios) -> dict:
    return {
        "id_transaccion": str(uuid.uuid4()),
        "cliente_id": PERFIL["_id"],
        "tarjeta_id": tarjeta_id,
        "importe": 42.5,
        "moneda": "EUR",
        "comercio": "Mercadona",
        "categoria": "alimentacion",
        "canal": "presencial",
        "ciudad": "Madrid",
        "lat": 40.4168,
        "lon": -3.7038,
        "fecha_hora": a_iso(fecha),
        **cambios,
    }


def rafaga(tarjeta_id: str, desde: datetime) -> list[dict]:
    return [transaccion(desde + timedelta(seconds=6 * i), tarjeta_id) for i in range(7)]


class Topico:
    def __init__(self, directorio: Path) -> None:
        self.directorio = directorio / "transacciones"
        self.directorio.mkdir()
        self._ficheros = 0

    def enviar(self, transacciones: list[dict]) -> None:
        self._ficheros += 1
        temporal = self.directorio.parent / f".lote-{self._ficheros}.json"
        temporal.write_text("\n".join(json.dumps(t) for t in transacciones) + "\n")
        temporal.rename(self.directorio / f"lote-{self._ficheros}.json")

    def leer(self, spark):
        lineas = spark.readStream.format("text").option("maxFilesPerTrigger", 1)
        return lineas.load(str(self.directorio)).select(
            F.col("value").cast("binary").alias("value"),
            F.current_timestamp().alias("timestamp"),
            F.lit("transacciones").alias("topic"),
            F.lit(0).alias("partition"),
            F.lit(0).cast("long").alias("offset"),
        )


def validas(spark, topico: Topico):
    return separar(parsear(topico.leer(spark), ESQUEMA), ESQUEMA)[0]


def test_el_watermark_descarta_los_eventos_tardios_y_limpia_el_estado(spark, tmp_path):
    topico = Topico(tmp_path)
    topico.enviar(
        rafaga("TAR-0000000000aa", INICIO)
        + [transaccion(INICIO + timedelta(minutes=10), "TAR-0000000000cc")]
    )
    consulta = (
        compras_por_ventana(validas(spark, topico), "2 minutes")
        .writeStream.format("memory")
        .queryName("rafagas_watermark")
        .outputMode("update")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        consulta.processAllAvailable()
        topico.enviar(
            rafaga("TAR-0000000000bb", INICIO + timedelta(minutes=1))
            + rafaga("TAR-0000000000dd", INICIO + timedelta(minutes=9))
        )
        consulta.processAllAvailable()
        progreso = consulta.recentProgress
    finally:
        consulta.stop()

    tarjetas = {fila.tarjeta_id for fila in spark.table("rafagas_watermark").collect()}
    assert tarjetas == {"TAR-0000000000aa", "TAR-0000000000dd"}
    assert progreso[-1]["eventTime"]["watermark"] == "2026-10-27T10:08:00.000Z"
    operadores = [p["stateOperators"][0] for p in progreso if p["stateOperators"]]
    assert sum(o["numRowsDroppedByWatermark"] for o in operadores) > 0
    assert sum(o["numRowsRemoved"] for o in operadores) > 0


def test_reiniciar_con_el_mismo_checkpoint_no_pierde_ni_duplica_alertas(spark, tmp_path):
    base = mongomock.MongoClient(tz_aware=True)["fraude"]
    base["clientes"].insert_one(PERFIL)
    redis = fakeredis.FakeRedis()
    contexto = ContextoProcesado(
        estado=EstadoTarjetasRedis(redis, 90000, 600),
        perfiles=CachePerfiles(base["clientes"], ttl_s=300),
        predictor=PredictorNulo(),
        alertas=base["alertas"],
        umbral_revision=0.2,
        umbral_bloqueo=0.5,
    )
    lotes = []

    def decidir_lote(lote, id_lote: int) -> None:
        filas = [fila.asDict() for fila in lote.collect()]
        lotes.append(id_lote)
        if filas:
            procesar_lote(pd.DataFrame(filas), contexto)

    topico = Topico(tmp_path)
    checkpoint = tmp_path / "checkpoint"

    def ejecutar_hasta_vaciar() -> None:
        consulta = (
            validas(spark, topico)
            .writeStream.foreachBatch(decidir_lote)
            .option("checkpointLocation", str(checkpoint))
            .start()
        )
        try:
            consulta.processAllAvailable()
        finally:
            consulta.stop()

    def estado_guardado() -> tuple:
        decisiones = {a["_id"]: a["decision"] for a in base["alertas"].find()}
        claves = (clave_historial(TARJETA), clave_bloqueadas(TARJETA))
        return decisiones, *(redis.zcard(clave) for clave in claves)

    topico.enviar([transaccion(INICIO), transaccion(INICIO + timedelta(minutes=9), **A_CORUNA)])
    ejecutar_hasta_vaciar()
    assert lotes == [0]
    assert list(estado_guardado()[0].values()) == ["BLOQUEADA"]

    ejecutar_hasta_vaciar()
    assert lotes == [0]

    topico.enviar([transaccion(INICIO + timedelta(minutes=20), **BARCELONA)])
    ejecutar_hasta_vaciar()
    assert lotes == [0, 1]
    antes = estado_guardado()
    assert sorted(antes[0].values()) == ["BLOQUEADA", "BLOQUEADA"]
    assert antes[1:] == (3, 2)

    for nombre in ("1", ".1.crc"):
        (checkpoint / "commits" / nombre).unlink(missing_ok=True)
    ejecutar_hasta_vaciar()
    assert lotes == [0, 1, 1]
    assert estado_guardado() == antes

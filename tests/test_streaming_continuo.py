import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from comun.esquema import cargar_esquema
from comun.tiempo import a_iso
from generador.perfiles import generar_perfil
from streaming.flujos import compras_por_ventana, parsear, separar

pytestmark = pytest.mark.spark

ESQUEMA = cargar_esquema()
INICIO = datetime(2026, 10, 27, 10, 0, tzinfo=UTC)
PERFIL = generar_perfil(1)
TARJETA = PERFIL["tarjetas"][0]["tarjeta_id"]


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

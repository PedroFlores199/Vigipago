import argparse
import json
import logging
import platform
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

import fakeredis
import mongomock
import pandas as pd

from carga.estadisticas import percentiles
from comun.config import cargar_config
from comun.registro import configurar_logging
from comun.tiempo import a_iso
from entrenamiento.historico import INICIO_HISTORICO, generar_dataset, matriz_y_etiquetas
from generador.perfiles import generar_perfiles
from generador.transacciones import GeneradorTransacciones
from streaming.enriquecimiento.estado_tarjetas import EstadoTarjetasRedis
from streaming.enriquecimiento.perfiles import CachePerfiles
from streaming.modelo.modelo import ModeloFraude
from streaming.modelo.predictor import Predictor
from streaming.procesado import ContextoProcesado, procesar_lote

logger = logging.getLogger(__name__)

PARTICIONES_KAFKA = 6


class Cronometro:
    def __init__(self, objeto) -> None:
        self._objeto = objeto
        self.segundos = 0.0

    def __getattr__(self, nombre: str):
        metodo = getattr(self._objeto, nombre)

        def medido(*args, **kwargs):
            inicio = time.perf_counter()
            try:
                return metodo(*args, **kwargs)
            finally:
                self.segundos += time.perf_counter() - inicio

        return medido


def modelo_de_prueba(semilla: int) -> ModeloFraude:
    datos = generar_dataset(clientes=200, dias=0.25, tps_medio=2.0, semilla=semilla)
    return ModeloFraude(semilla=semilla).entrenar(*matriz_y_etiquetas(datos))


def lotes_de_particion(
    perfiles: list[dict], tps: float, tamano: int, repeticiones: int, semilla: int
) -> list[pd.DataFrame]:
    generador = GeneradorTransacciones(perfiles[::PARTICIONES_KAFKA], semilla=semilla)
    tps_particion = tps / PARTICIONES_KAFKA
    duracion = tamano / tps_particion
    lotes = []
    momento = INICIO_HISTORICO + timedelta(hours=12)
    for _ in range(repeticiones):
        eventos = sorted(
            generador.generar(momento, duracion, tps_particion), key=lambda e: e.enviar_en
        )
        filas = [
            {**evento.transaccion, "kafka_ts": evento.enviar_en.replace(tzinfo=None)}
            for evento in eventos[:tamano]
        ]
        lotes.append(pd.DataFrame(filas))
        momento += timedelta(seconds=duracion)
    return lotes


def precargar_historial(
    estado: EstadoTarjetasRedis, lotes: list[pd.DataFrame], compras: int, intervalo_s: float
) -> int:
    tarjetas = {}
    for lote in lotes:
        for fila in lote.itertuples(index=False):
            tarjetas.setdefault(fila.tarjeta_id, fila)
    for tarjeta_id, fila in tarjetas.items():
        primera = datetime.fromisoformat(fila.fecha_hora.replace("Z", "+00:00"))
        for indice in range(compras):
            estado.registrar(
                {
                    "id_transaccion": f"previa-{tarjeta_id}-{indice}",
                    "tarjeta_id": tarjeta_id,
                    "importe": 25.0,
                    "lat": fila.lat,
                    "lon": fila.lon,
                    "fecha_hora": a_iso(primera - timedelta(seconds=intervalo_s * (indice + 1))),
                }
            )
    return len(tarjetas)


def medir_tamano(
    contexto: ContextoProcesado,
    estado: Cronometro,
    predictor: Cronometro,
    lotes: list[pd.DataFrame],
) -> dict:
    procesar_lote(lotes[0], contexto)
    duraciones = []
    estado.segundos = predictor.segundos = 0.0
    for lote in lotes[1:]:
        inicio = time.perf_counter()
        procesar_lote(lote, contexto)
        duraciones.append((time.perf_counter() - inicio) * 1000)
    transacciones = sum(len(lote) for lote in lotes[1:])
    total_ms = sum(duraciones)
    return {
        "transacciones_por_lote": len(lotes[1]),
        "lotes_medidos": len(duraciones),
        "ms_por_lote": percentiles(duraciones),
        "us_por_transaccion": round(1000 * total_ms / transacciones, 1),
        "reparto_porcentaje": {
            "estado_de_tarjeta": round(100 * estado.segundos * 1000 / total_ms, 1),
            "modelo": round(100 * predictor.segundos * 1000 / total_ms, 1),
        },
    }


def medir_tamano_con_estado(
    perfiles: list[dict],
    cache: CachePerfiles,
    base,
    predictor: Predictor,
    tps: float,
    tamano: int,
    repeticiones: int,
    historial: int,
    semilla: int,
) -> dict:
    estado = EstadoTarjetasRedis(fakeredis.FakeRedis(), 90_000, 600, max_compras=historial)
    lotes = lotes_de_particion(perfiles, tps, tamano, repeticiones + 1, semilla)
    tarjetas = sum(len(perfil["tarjetas"]) for perfil in perfiles)
    precargar_historial(estado, lotes, historial, intervalo_s=tarjetas / tps)
    estado_medido = Cronometro(estado)
    predictor_medido = Cronometro(predictor)
    contexto = ContextoProcesado(
        estado=estado_medido,
        perfiles=cache,
        predictor=predictor_medido,
        alertas=base["alertas"],
        umbral_revision=0.3,
        umbral_bloqueo=0.6,
    )
    return medir_tamano(contexto, estado_medido, predictor_medido, lotes)


def ejecutar(
    clientes: int,
    tps: float,
    tamanos: list[int],
    repeticiones: int,
    historial: int,
    ruta_modelo: str | None,
    semilla: int = 5,
) -> dict:
    perfiles = generar_perfiles(clientes)
    base = mongomock.MongoClient(tz_aware=True)["fraude"]
    base["clientes"].insert_many([dict(perfil) for perfil in perfiles])
    cache = CachePerfiles(base["clientes"], ttl_s=300)
    cache.precargar()
    with tempfile.TemporaryDirectory() as temporal:
        if ruta_modelo is None:
            ruta = modelo_de_prueba(semilla).guardar(Path(temporal) / "modelo.joblib")
        else:
            ruta = Path(ruta_modelo)
        predictor = Predictor(ruta)
        if not predictor.disponible:
            raise FileNotFoundError(f"No hay modelo en {ruta}")
        resultados = [
            medir_tamano_con_estado(
                perfiles, cache, base, predictor, tps, tamano, repeticiones, historial, semilla
            )
            for tamano in tamanos
        ]
    return {
        "fecha": datetime.now().isoformat(timespec="seconds"),
        "maquina": f"{platform.machine()} {platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "parametros": {
            "clientes": clientes,
            "tps": tps,
            "particiones": PARTICIONES_KAFKA,
            "historial_por_tarjeta": historial,
            "modelo": ruta_modelo or "entrenado para la prueba",
        },
        "resultados": resultados,
    }


def tabla_markdown(informe: dict) -> str:
    lineas = [
        "| Transacciones por lote | p50 (ms) | p95 (ms) | µs por transacción "
        "| Estado de tarjeta | Modelo |",
        "|---|---|---|---|---|---|",
    ]
    for fila in informe["resultados"]:
        reparto = fila["reparto_porcentaje"]
        lineas.append(
            f"| {fila['transacciones_por_lote']} | {fila['ms_por_lote']['p50']:.1f} "
            f"| {fila['ms_por_lote']['p95']:.1f} | {fila['us_por_transaccion']:.0f} "
            f"| {reparto['estado_de_tarjeta']:.0f} % | {reparto['modelo']:.0f} % |"
        )
    return "\n".join(lineas)


def main() -> None:
    config = cargar_config()
    configurar_logging(config.nivel_log)
    parser = argparse.ArgumentParser(
        description="Mide en local lo que tarda procesar_lote, lo que ejecuta cada partición"
    )
    parser.add_argument("--clientes", type=int, default=config.clientes)
    parser.add_argument("--tps", type=float, default=config.tps)
    parser.add_argument("--tamanos", default="20,100,500")
    parser.add_argument("--repeticiones", type=int, default=30)
    parser.add_argument("--historial", type=int, default=config.max_compras_historial)
    parser.add_argument("--modelo", default=None)
    parser.add_argument("--salida", default="carga/resultados")
    args = parser.parse_args()

    informe = ejecutar(
        args.clientes,
        args.tps,
        [int(tamano) for tamano in args.tamanos.split(",")],
        args.repeticiones,
        args.historial,
        args.modelo,
    )
    salida = Path(args.salida)
    salida.mkdir(parents=True, exist_ok=True)
    fichero = salida / f"benchmark_procesado_{datetime.now():%Y%m%d_%H%M%S}.json"
    fichero.write_text(json.dumps(informe, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("Procesado de un micro-lote por partición:\n%s", tabla_markdown(informe))
    logger.info("Resultados guardados en %s", fichero)


if __name__ == "__main__":
    main()

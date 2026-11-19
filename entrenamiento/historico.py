from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd

from comun.config import cargar_config
from comun.features import calcular_features
from comun.tiempo import hora_local
from generador.perfiles import generar_perfiles
from generador.transacciones import Evento, GeneradorTransacciones
from streaming.enriquecimiento.estado_tarjetas import EstadoTarjetasMemoria
from streaming.modelo.modelo import matriz
from streaming.reglas.motor import BLOQUEADA, decidir, evaluar_reglas

INICIO_HISTORICO = datetime(2026, 9, 7, tzinfo=UTC)
PASO_S = 60
CLIENTES_ENTRENAMIENTO = 200
ACTIVIDAD_POR_HORA = (
    0.15,
    0.1,
    0.08,
    0.08,
    0.1,
    0.2,
    0.4,
    0.7,
    0.9,
    1.0,
    1.0,
    1.0,
    1.0,
    1.0,
    0.95,
    0.9,
    0.9,
    0.95,
    1.0,
    1.0,
    0.9,
    0.7,
    0.45,
    0.25,
)


def simular_eventos(
    perfiles: list[dict],
    horas: float,
    tps_medio: float,
    semilla: int,
    tasa_fraude: float = 0.015,
    intervalo_minimo_s: float = 15.0,
    inicio: datetime = INICIO_HISTORICO,
) -> list[Evento]:
    generador = GeneradorTransacciones(
        perfiles,
        tasa_fraude=tasa_fraude,
        intervalo_minimo_s=intervalo_minimo_s,
        semilla=semilla,
    )
    pico = tps_medio * len(ACTIVIDAD_POR_HORA) / sum(ACTIVIDAD_POR_HORA)
    eventos: list[Evento] = []
    for paso in range(int(horas * 3600 / PASO_S)):
        momento = inicio + timedelta(seconds=paso * PASO_S)
        tps = pico * ACTIVIDAD_POR_HORA[hora_local(momento)]
        eventos.extend(generador.generar(momento, PASO_S, tps))
    return sorted(eventos, key=lambda evento: evento.enviar_en)


def tarjetas_de(clientes: int, semilla_perfiles: int = 42) -> int:
    return sum(len(perfil["tarjetas"]) for perfil in generar_perfiles(clientes, semilla_perfiles))


def tps_de_entrenamiento(clientes: int, tps_despliegue: float, clientes_despliegue: int) -> float:
    ritmo_por_tarjeta = tps_despliegue / tarjetas_de(clientes_despliegue)
    return ritmo_por_tarjeta * tarjetas_de(clientes)


def construir_dataset(perfiles: list[dict], eventos: list[Evento]) -> pd.DataFrame:
    por_id = {perfil["_id"]: perfil for perfil in perfiles}
    estado = EstadoTarjetasMemoria(cargar_config().max_compras_historial)
    sin_reglas: list = []
    columnas: dict[str, list] = {
        nombre: []
        for nombre in (
            "id_transaccion",
            "tarjeta_id",
            "fecha_hora",
            "importe",
            "es_fraude",
            "patron",
            "incidente",
            "features",
            "resultados",
        )
    }
    for evento in eventos:
        transaccion = evento.transaccion
        perfil = por_id.get(transaccion["cliente_id"])
        previo = estado.leer(
            transaccion["tarjeta_id"], evento.fecha_hora, transaccion["id_transaccion"]
        )
        features = calcular_features(transaccion, previo, perfil)
        resultados = evaluar_reglas(transaccion, features, perfil)
        bloqueada = decidir(resultados, 0.0, 1.0, 1.0).decision == BLOQUEADA
        estado.registrar(transaccion, bloqueada=bloqueada)
        columnas["id_transaccion"].append(transaccion["id_transaccion"])
        columnas["tarjeta_id"].append(transaccion["tarjeta_id"])
        columnas["fecha_hora"].append(evento.fecha_hora)
        columnas["importe"].append(transaccion["importe"])
        columnas["es_fraude"].append(int(evento.es_fraude))
        columnas["patron"].append(evento.patron or "normal")
        columnas["incidente"].append(evento.incidente)
        columnas["features"].append(features)
        columnas["resultados"].append(resultados or sin_reglas)
    return pd.DataFrame(columnas)


def generar_dataset(
    clientes: int,
    dias: float,
    tps_medio: float,
    semilla: int,
    semilla_perfiles: int = 42,
) -> pd.DataFrame:
    perfiles = generar_perfiles(clientes, semilla_perfiles)
    eventos = simular_eventos(perfiles, dias * 24, tps_medio, semilla)
    return construir_dataset(perfiles, eventos)


def dividir_temporal(
    datos: pd.DataFrame, fraccion: float = 0.8
) -> tuple[pd.DataFrame, pd.DataFrame]:
    ordenados = datos.sort_values("fecha_hora").reset_index(drop=True)
    corte = int(len(ordenados) * fraccion)
    return ordenados.iloc[:corte], ordenados.iloc[corte:]


def matriz_y_etiquetas(datos: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    return matriz(list(datos["features"])), datos["es_fraude"].to_numpy(dtype=int)

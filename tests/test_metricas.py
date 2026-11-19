from datetime import UTC, datetime

import pytest

from comun.latencias import histograma
from streaming.metricas import (
    SQL_COLUMNAS_LATENCIA,
    AcumuladorMetricas,
    EscritorMetricas,
    FilaMetricas,
    ResumenLote,
)

FECHA = datetime(2026, 10, 27, 10, tzinfo=UTC)


class Reloj:
    def __init__(self) -> None:
        self.ahora = 0.0

    def __call__(self) -> float:
        return self.ahora


def test_agrega_cada_10_segundos():
    reloj = Reloj()
    acumulador = AcumuladorMetricas(10, reloj=reloj, fecha=lambda: FECHA)
    reloj.ahora = 4
    primero = tuple(histograma([1000.0] * 400))
    assert acumulador.registrar(ResumenLote(400, 4, 10, 400_000.0, 1500.0, primero)) is None
    reloj.ahora = 10.5
    segundo = tuple(histograma([700.0] * 600 + [2500.0] * 50))
    fila = acumulador.registrar(ResumenLote(650, 6, 5, 520_000.0, 2500.0, segundo))
    assert fila.transacciones == 1050
    assert fila.transacciones_por_segundo == pytest.approx(100.0)
    assert fila.porcentaje_bloqueadas == pytest.approx(100 * 10 / 1050, abs=1e-3)
    assert fila.latencia_media_ms == pytest.approx(876.2, abs=0.1)
    assert fila.latencia_max_ms == 2500.0
    assert 650 < fila.latencia_p50_ms <= 700
    assert 950 < fila.latencia_p95_ms <= 1000
    assert 2400 < fila.latencia_p99_ms <= 2500
    assert sum(fila.cubetas_latencia) == 1050
    assert fila.como_tupla()[-1] == list(fila.cubetas_latencia)
    reloj.ahora = 12
    assert acumulador.registrar(ResumenLote(10, 0, 0, 100.0, 10.0)) is None


class Cursor:
    def __init__(self, ejecutadas: list) -> None:
        self._ejecutadas = ejecutadas

    def __enter__(self):
        return self

    def __exit__(self, *excepcion):
        return False

    def execute(self, sql, parametros=None):
        self._ejecutadas.append(parametros if parametros is not None else sql)


class Conexion:
    closed = False

    def __init__(self) -> None:
        self.ejecutadas: list = []

    def __enter__(self):
        return self

    def __exit__(self, *excepcion):
        return False

    def cursor(self):
        return Cursor(self.ejecutadas)


def test_escribe_en_postgres_y_reconecta_tras_un_error():
    conexion = Conexion()
    intentos = []

    def conectar(dsn):
        intentos.append(dsn)
        if len(intentos) == 1:
            raise ConnectionError("PostgreSQL no disponible")
        return conexion

    escritor = EscritorMetricas("postgresql://prueba", conectar=conectar)
    cubetas = tuple(histograma([800.0] * 1000))
    fila = FilaMetricas(FECHA, 10.0, 1000, 100.0, 1.5, 3.0, 800.0, 2000.0, 790, 798, 800, cubetas)
    escritor.insertar(fila)
    escritor.insertar(fila)
    escritor.insertar(fila)
    assert len(intentos) == 2
    assert conexion.ejecutadas == [SQL_COLUMNAS_LATENCIA, fila.como_tupla(), fila.como_tupla()]

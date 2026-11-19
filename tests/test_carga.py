from datetime import UTC, datetime

import pytest

from carga.estadisticas import percentiles
from carga.estadisticas import tabla_markdown as tabla_percentiles
from carga.latencias import leer_ventanas, resumen_latencias, tabla_markdown
from carga.prueba_carga import RegistroLatencias, resumen
from comun.latencias import histograma
from generador.transacciones import Evento


def evento(identificador: str) -> Evento:
    fecha = datetime(2026, 10, 27, tzinfo=UTC)
    return Evento({"id_transaccion": identificador}, fecha, fecha, False)


def test_percentiles():
    valores = percentiles([float(i) for i in range(1, 101)])
    assert valores["p50"] == 50.5
    assert valores["p99"] == 99.01
    assert valores["max"] == 100.0
    assert percentiles([])["p95"] == 0.0


def test_tabla_markdown():
    tabla = tabla_percentiles({"Redis": percentiles([1.0, 2.0])})
    assert tabla.splitlines()[0].startswith("| | media (ms)")
    assert "| Redis | 1.50 |" in tabla


def test_latencia_extremo_a_extremo():
    registro = RegistroLatencias()
    registro.al_enviar(evento("a"), 100.0)
    registro.al_enviar(evento("b"), 100.5)
    registro.al_enviar(evento("c"), 101.0)
    registro.al_decidir("a", 100.8)
    registro.al_decidir("b", 106.5)
    registro.al_decidir("a", 109.0)
    assert sorted(registro.latencias_ms()) == pytest.approx([800.0, 6000.0])
    assert registro.pendientes() == 1
    informe = resumen(registro, tps=3, duracion_s=1.0, poblacion={}, latencia_decision={"p95": 1})
    assert informe["decisiones_recibidas"] == 2
    assert informe["latencia_de_decision_en_el_streaming_ms"] == {"p95": 1}
    assert informe["sin_decision"] == 1
    assert informe["porcentaje_bajo_5_s"] == 50.0


class CursorMetricas:
    def __init__(self, filas: list) -> None:
        self.filas = filas
        self.parametros = None

    def __enter__(self):
        return self

    def __exit__(self, *excepcion):
        return False

    def execute(self, sql, parametros):
        self.parametros = parametros

    def fetchall(self):
        return self.filas


class ConexionMetricas:
    def __init__(self, filas: list) -> None:
        self.cursor_falso = CursorMetricas(filas)
        self.cerrada = False

    def cursor(self):
        return self.cursor_falso

    def close(self):
        self.cerrada = True


def test_percentiles_de_la_latencia_guardada_en_postgres():
    filas = [
        (900.0, histograma([300.0] * 500 + [900.0] * 500)),
        (6000.0, histograma([300.0] * 900 + [6000.0] * 100)),
    ]
    conexion = ConexionMetricas(filas)
    desde = datetime(2026, 10, 27, 10, tzinfo=UTC)
    ventanas = leer_ventanas("postgresql://prueba", desde, desde, conectar=lambda dsn: conexion)
    assert conexion.cerrada
    assert conexion.cursor_falso.parametros == (desde, desde)
    resultado = resumen_latencias(ventanas)
    assert resultado["ventanas"] == 2
    assert resultado["decisiones"] == 2000
    assert 250 < resultado["p50"] <= 300
    assert 850 < resultado["p95"] <= 900
    assert 5000 < resultado["p99"] <= 6000
    assert resultado["max"] == 6000.0
    assert resultado["porcentaje_bajo_5_s"] == 95.0
    assert "| 2000 |" in tabla_markdown(resultado)


def test_sin_histogramas_no_hay_percentiles():
    resultado = resumen_latencias([])
    assert resultado == {"ventanas": 0, "decisiones": 0}
    assert tabla_markdown(resultado).startswith("No hay decisiones")

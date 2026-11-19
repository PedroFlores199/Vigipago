import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import psycopg2

from comun.latencias import NUM_CUBETAS, percentil, sumar
from comun.tiempo import ahora_utc

logger = logging.getLogger(__name__)

SQL_COLUMNAS_LATENCIA = """
    ALTER TABLE metricas
        ADD COLUMN IF NOT EXISTS latencia_p50_ms DOUBLE PRECISION,
        ADD COLUMN IF NOT EXISTS latencia_p95_ms DOUBLE PRECISION,
        ADD COLUMN IF NOT EXISTS latencia_p99_ms DOUBLE PRECISION,
        ADD COLUMN IF NOT EXISTS cubetas_latencia INTEGER[]
"""
SQL_INSERTAR = """
    INSERT INTO metricas (
        fecha, ventana_segundos, transacciones, transacciones_por_segundo,
        porcentaje_bloqueadas, porcentaje_revisadas, latencia_media_ms, latencia_max_ms,
        latencia_p50_ms, latencia_p95_ms, latencia_p99_ms, cubetas_latencia
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (fecha) DO NOTHING
"""


@dataclass(frozen=True)
class ResumenLote:
    transacciones: int
    bloqueadas: int
    revisadas: int
    suma_latencia_ms: float
    max_latencia_ms: float
    cubetas_latencia: tuple[int, ...] = (0,) * NUM_CUBETAS


@dataclass(frozen=True)
class FilaMetricas:
    fecha: datetime
    ventana_segundos: float
    transacciones: int
    transacciones_por_segundo: float
    porcentaje_bloqueadas: float
    porcentaje_revisadas: float
    latencia_media_ms: float
    latencia_max_ms: float
    latencia_p50_ms: float
    latencia_p95_ms: float
    latencia_p99_ms: float
    cubetas_latencia: tuple[int, ...]

    def como_tupla(self) -> tuple:
        return (
            self.fecha,
            self.ventana_segundos,
            self.transacciones,
            self.transacciones_por_segundo,
            self.porcentaje_bloqueadas,
            self.porcentaje_revisadas,
            self.latencia_media_ms,
            self.latencia_max_ms,
            self.latencia_p50_ms,
            self.latencia_p95_ms,
            self.latencia_p99_ms,
            list(self.cubetas_latencia),
        )


class AcumuladorMetricas:
    def __init__(
        self,
        intervalo_s: float = 10.0,
        reloj: Callable[[], float] = time.monotonic,
        fecha: Callable[[], datetime] = ahora_utc,
    ) -> None:
        self._intervalo_s = intervalo_s
        self._reloj = reloj
        self._fecha = fecha
        self._reiniciar(reloj())

    def _reiniciar(self, inicio: float) -> None:
        self._inicio = inicio
        self._transacciones = 0
        self._bloqueadas = 0
        self._revisadas = 0
        self._suma_latencia = 0.0
        self._max_latencia = 0.0
        self._cubetas = [0] * NUM_CUBETAS

    def registrar(self, resumen: ResumenLote) -> FilaMetricas | None:
        self._transacciones += resumen.transacciones
        self._bloqueadas += resumen.bloqueadas
        self._revisadas += resumen.revisadas
        self._suma_latencia += resumen.suma_latencia_ms
        self._max_latencia = max(self._max_latencia, resumen.max_latencia_ms)
        self._cubetas = sumar(self._cubetas, resumen.cubetas_latencia)
        ahora = self._reloj()
        transcurrido = ahora - self._inicio
        if transcurrido < self._intervalo_s:
            return None
        total = max(self._transacciones, 1)
        fila = FilaMetricas(
            fecha=self._fecha(),
            ventana_segundos=round(transcurrido, 3),
            transacciones=self._transacciones,
            transacciones_por_segundo=round(self._transacciones / transcurrido, 2),
            porcentaje_bloqueadas=round(100 * self._bloqueadas / total, 3),
            porcentaje_revisadas=round(100 * self._revisadas / total, 3),
            latencia_media_ms=round(self._suma_latencia / total, 1),
            latencia_max_ms=round(self._max_latencia, 1),
            latencia_p50_ms=percentil(self._cubetas, 50, self._max_latencia),
            latencia_p95_ms=percentil(self._cubetas, 95, self._max_latencia),
            latencia_p99_ms=percentil(self._cubetas, 99, self._max_latencia),
            cubetas_latencia=tuple(self._cubetas),
        )
        self._reiniciar(ahora)
        return fila


class EscritorMetricas:
    def __init__(self, dsn: str, conectar: Callable = psycopg2.connect) -> None:
        self._dsn = dsn
        self._conectar = conectar
        self._conexion = None

    def _conexion_abierta(self):
        if self._conexion is None or getattr(self._conexion, "closed", False):
            conexion = self._conectar(self._dsn)
            with conexion, conexion.cursor() as cursor:
                cursor.execute(SQL_COLUMNAS_LATENCIA)
            self._conexion = conexion
        return self._conexion

    def insertar(self, fila: FilaMetricas) -> None:
        try:
            conexion = self._conexion_abierta()
            with conexion, conexion.cursor() as cursor:
                cursor.execute(SQL_INSERTAR, fila.como_tupla())
        except Exception:
            logger.exception("No se pudieron guardar las métricas en PostgreSQL")
            self._conexion = None

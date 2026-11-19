import argparse
import json
import logging
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2

from comun.config import cargar_config
from comun.latencias import percentil, porcentaje_hasta, sumar
from comun.registro import configurar_logging
from comun.tiempo import a_iso, ahora_utc, desde_iso

logger = logging.getLogger(__name__)

SQL_VENTANAS = """
    SELECT latencia_max_ms, cubetas_latencia
    FROM metricas
    WHERE fecha >= %s AND fecha < %s AND cubetas_latencia IS NOT NULL
    ORDER BY fecha
"""


def leer_ventanas(
    dsn: str, desde: datetime, hasta: datetime, conectar: Callable = psycopg2.connect
) -> list[tuple[float, list[int]]]:
    with closing(conectar(dsn)) as conexion, conexion.cursor() as cursor:
        cursor.execute(SQL_VENTANAS, (desde, hasta))
        return [(float(maximo), list(cubetas)) for maximo, cubetas in cursor.fetchall()]


def resumen_latencias(ventanas: list[tuple[float, list[int]]]) -> dict:
    if not ventanas:
        return {"ventanas": 0, "decisiones": 0}
    cubetas = sumar(*(cubetas for _, cubetas in ventanas))
    maximo = max(maximo for maximo, _ in ventanas)
    return {
        "ventanas": len(ventanas),
        "decisiones": sum(cubetas),
        "p50": percentil(cubetas, 50, maximo),
        "p95": percentil(cubetas, 95, maximo),
        "p99": percentil(cubetas, 99, maximo),
        "max": round(maximo, 1),
        "porcentaje_bajo_2_s": porcentaje_hasta(cubetas, 2000),
        "porcentaje_bajo_5_s": porcentaje_hasta(cubetas, 5000),
    }


def tabla_markdown(resumen: dict) -> str:
    if not resumen["decisiones"]:
        return "No hay decisiones con histograma de latencia en ese intervalo."
    return "\n".join(
        [
            "| Decisiones | p50 (ms) | p95 (ms) | p99 (ms) | máx. (ms) | ≤ 2 s | ≤ 5 s |",
            "|---|---|---|---|---|---|---|",
            f"| {resumen['decisiones']} | {resumen['p50']:.0f} | {resumen['p95']:.0f} "
            f"| {resumen['p99']:.0f} | {resumen['max']:.0f} "
            f"| {resumen['porcentaje_bajo_2_s']:.2f} % | {resumen['porcentaje_bajo_5_s']:.2f} % |",
        ]
    )


def main() -> None:
    config = cargar_config()
    configurar_logging(config.nivel_log)
    parser = argparse.ArgumentParser(
        description="Percentiles de la latencia de decisión guardada en PostgreSQL"
    )
    parser.add_argument("--minutos", type=float, default=15, help="Últimos N minutos")
    parser.add_argument("--desde", default=None, help="Inicio en ISO 8601, en UTC")
    parser.add_argument("--hasta", default=None, help="Fin en ISO 8601, en UTC")
    parser.add_argument("--salida", default="carga/resultados")
    args = parser.parse_args()

    hasta = desde_iso(args.hasta) if args.hasta else ahora_utc()
    desde = desde_iso(args.desde) if args.desde else hasta - timedelta(minutes=args.minutos)
    resumen = {
        "desde": a_iso(desde),
        "hasta": a_iso(hasta),
        **resumen_latencias(leer_ventanas(config.postgres_dsn, desde, hasta)),
    }
    salida = Path(args.salida)
    salida.mkdir(parents=True, exist_ok=True)
    fichero = salida / f"latencias_{datetime.now():%Y%m%d_%H%M%S}.json"
    fichero.write_text(json.dumps(resumen, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info(
        "Latencia de decisión del %s al %s:\n%s",
        resumen["desde"],
        resumen["hasta"],
        tabla_markdown(resumen),
    )
    logger.info("Resultados guardados en %s", fichero)


if __name__ == "__main__":
    main()

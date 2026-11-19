import json
import re
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
TABLERO = RAIZ / "grafana" / "dashboards" / "fraude.json"
TABLA = RAIZ / "postgres" / "01_metricas.sql"


def columnas_de_metricas() -> set[str]:
    sql = TABLA.read_text(encoding="utf-8")
    return set(re.findall(r"^\s+(\w+) [A-Z]", sql, flags=re.MULTILINE))


def test_los_paneles_de_grafana_usan_columnas_que_existen():
    columnas = columnas_de_metricas()
    assert {"latencia_p50_ms", "latencia_p95_ms", "latencia_p99_ms", "cubetas_latencia"} <= columnas
    tablero = json.loads(TABLERO.read_text(encoding="utf-8"))
    usadas = set()
    for panel in tablero["panels"]:
        for objetivo in panel["targets"]:
            seleccion = objetivo["rawSql"].split(" FROM ")[0]
            usadas |= set(re.findall(r"\b([a-z]+_[a-z0-9_]+)\b", seleccion))
    assert usadas
    assert usadas <= columnas
    titulos = [panel["title"] for panel in tablero["panels"]]
    assert "Latencia p95 de decisión" in titulos

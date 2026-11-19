import pandas as pd
import pytest

from entrenamiento.evaluar import (
    comparar,
    decisiones,
    informe,
    metricas,
    recall_por_patron,
    svg_curva,
    tabla_umbrales,
)
from entrenamiento.historico import dividir_temporal, generar_dataset, matriz_y_etiquetas
from streaming.modelo.modelo import ModeloFraude


@pytest.fixture(scope="module")
def resultado():
    datos = generar_dataset(clientes=300, dias=0.5, tps_medio=2.0, semilla=31)
    entrenamiento, validacion = dividir_temporal(datos)
    modelo = ModeloFraude(n_estimadores=100).entrenar(*matriz_y_etiquetas(entrenamiento))
    x, _ = matriz_y_etiquetas(validacion)
    return decisiones(validacion, modelo.puntuar(x), umbral_revision=0.2, umbral_bloqueo=0.5)


def test_recall_por_transaccion_por_incidente_y_en_euros():
    filas = [("prueba", "inc-1", 1.0, True, i == 0) for i in range(4)]
    filas.append(("viaje", "inc-2", 500.0, True, False))
    filas += [("normal", None, 20.0, False, i == 0) for i in range(10)]
    datos = pd.DataFrame(filas, columns=["patron", "incidente", "importe", "es_fraude", "marcada"])
    valores = metricas(datos, datos["marcada"])
    assert valores["alertas"] == 2
    assert valores["precision"] == 0.5
    assert valores["recall_transacciones"] == pytest.approx(1 / 5)
    assert valores["recall_incidentes"] == pytest.approx(1 / 2)
    assert valores["recall_euros"] == pytest.approx(1 / 504)
    assert valores["legitimas_afectadas_pct"] == pytest.approx(10.0)


def test_compara_las_tres_estrategias_en_alerta_y_en_bloqueo(resultado):
    tabla = comparar(resultado).set_index(["nivel", "estrategia"])
    assert len(tabla) == 6
    combinado = tabla.loc[("alerta", "reglas_y_modelo"), "recall_incidentes"]
    assert combinado >= tabla.loc[("alerta", "solo_reglas"), "recall_incidentes"]
    assert combinado >= tabla.loc[("alerta", "solo_modelo"), "recall_incidentes"]
    for estrategia in ("solo_reglas", "solo_modelo", "reglas_y_modelo"):
        bloqueo = tabla.loc[("bloqueo", estrategia)]
        assert bloqueo["alertas"] <= tabla.loc[("alerta", estrategia), "alertas"]
    assert tabla.loc[("alerta", "solo_reglas"), "precision"] > 0.5


def test_recall_por_patron_cuenta_incidentes(resultado):
    por_patron = recall_por_patron(resultado).set_index("patron")
    assert {"prueba_tarjeta", "viaje_imposible"} <= set(por_patron.index)
    prueba = por_patron.loc["prueba_tarjeta"]
    assert prueba["incidentes"] < prueba["transacciones"] <= 10 * prueba["incidentes"]
    viaje = por_patron.loc["viaje_imposible"]
    assert viaje["transacciones"] == viaje["incidentes"]
    assert 0 <= prueba["reglas_y_modelo_bloqueo"] <= prueba["reglas_y_modelo_alerta"] <= 1


def test_tabla_de_umbrales_y_curva(resultado):
    umbrales = tabla_umbrales(resultado, (0.1, 0.5, 0.9))
    recall = list(umbrales["recall_transacciones"])
    assert recall == sorted(recall, reverse=True)
    curva = svg_curva(resultado, 0.2, 0.5)
    assert curva.startswith("<svg") and curva.rstrip().endswith("</svg>")
    assert curva.count("<circle") == 2
    assert "<polyline" in curva


def test_informe_en_markdown(resultado):
    texto = informe(
        comparar(resultado),
        recall_por_patron(resultado),
        tabla_umbrales(resultado),
        len(resultado),
        10,
        {"semilla": 31, "umbral_revision": 0.2, "umbral_bloqueo": 0.5},
    )
    assert "## Comparativa: alerta (REVISAR o BLOQUEADA)" in texto
    assert "## Comparativa: solo BLOQUEADA" in texto
    assert "| Reglas y modelo |" in texto
    assert "## Recall por patrón de fraude, por incidente" in texto
    assert "curva_precision_recall.svg" in texto

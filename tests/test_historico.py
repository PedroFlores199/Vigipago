from datetime import UTC, datetime, timedelta
from statistics import median

import pytest

from entrenamiento.entrenar import entrenado_con_otro_ritmo
from entrenamiento.historico import (
    CLIENTES_ENTRENAMIENTO,
    construir_dataset,
    simular_eventos,
    tarjetas_de,
    tps_de_entrenamiento,
)
from generador.perfiles import generar_perfiles
from generador.transacciones import GeneradorTransacciones
from streaming.modelo.modelo import ModeloFraude

MEDIODIA = datetime(2026, 9, 7, 10, tzinfo=UTC)


def test_el_entrenamiento_compra_al_mismo_ritmo_por_tarjeta_que_el_despliegue():
    tps = tps_de_entrenamiento(CLIENTES_ENTRENAMIENTO, 100, 2000)
    assert tps / tarjetas_de(CLIENTES_ENTRENAMIENTO) == pytest.approx(100 / tarjetas_de(2000))


def _minutos_entre_compras(perfiles, eventos) -> float:
    datos = construir_dataset(perfiles, eventos)
    normales = datos[datos["es_fraude"] == 0]["features"]
    return median(f["minutos_desde_ultima"] for f in normales if f["minutos_desde_ultima"])


def test_las_features_de_ritmo_del_historico_se_parecen_a_las_del_despliegue():
    despliegue = generar_perfiles(2000)
    generador = GeneradorTransacciones(despliegue, semilla=1)
    eventos = []
    for segundo in range(300):
        eventos.extend(generador.generar(MEDIODIA + timedelta(seconds=segundo), 1.0, 100))
    en_docker = _minutos_entre_compras(despliegue, eventos)

    perfiles = generar_perfiles(CLIENTES_ENTRENAMIENTO)
    tps = tps_de_entrenamiento(CLIENTES_ENTRENAMIENTO, 100, 2000)
    historico = simular_eventos(perfiles, 1.0, tps, semilla=2, inicio=MEDIODIA)
    assert 0.5 < _minutos_entre_compras(perfiles, historico) / en_docker < 2

    mil_clientes = generar_perfiles(1000)
    a_1_tps = simular_eventos(mil_clientes, 4.0, 1.0, semilla=2, inicio=MEDIODIA)
    assert _minutos_entre_compras(mil_clientes, a_1_tps) / en_docker > 10


def test_reentrena_si_el_modelo_se_hizo_con_otro_ritmo(tmp_path):
    modelo = ModeloFraude(n_estimadores=5)
    ruta = tmp_path / "modelo.joblib"
    modelo.metadatos = {"origen": {"segundos_entre_compras_por_tarjeta": 43.0}}
    modelo.guardar(ruta)
    assert not entrenado_con_otro_ritmo(ruta, 45.0)
    assert entrenado_con_otro_ritmo(ruta, 2137.0)
    modelo.metadatos = {}
    modelo.guardar(ruta)
    assert entrenado_con_otro_ritmo(ruta, 45.0)

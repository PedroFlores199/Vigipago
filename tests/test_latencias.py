import numpy as np
import pytest

from comun.latencias import (
    LIMITES_MS,
    NUM_CUBETAS,
    cubeta,
    histograma,
    percentil,
    porcentaje_hasta,
    sumar,
)


def test_cada_latencia_cae_en_la_cubeta_de_su_limite_superior():
    assert cubeta(0.0) == 0
    assert cubeta(50.0) == 0
    assert cubeta(50.1) == 1
    assert LIMITES_MS[cubeta(5000.0)] == 5000
    assert cubeta(300_000.1) == NUM_CUBETAS - 1
    assert list(LIMITES_MS) == sorted(set(LIMITES_MS))


def test_los_percentiles_del_histograma_se_parecen_a_los_exactos():
    rng = np.random.default_rng(3)
    latencias = rng.lognormal(mean=np.log(700), sigma=0.5, size=20_000)
    cubetas = histograma(latencias)
    assert sum(cubetas) == len(latencias)
    for cuantil in (50, 95, 99):
        exacto = float(np.percentile(latencias, cuantil))
        anchura = LIMITES_MS[cubeta(exacto)] - LIMITES_MS[cubeta(exacto) - 1]
        assert percentil(cubetas, cuantil) == pytest.approx(exacto, abs=anchura)


def test_el_percentil_no_pasa_del_maximo_observado():
    cubetas = histograma([410.0, 420.0, 430.0])
    assert percentil(cubetas, 99) == pytest.approx(449.0, abs=0.5)
    assert percentil(cubetas, 99, maximo_ms=430.0) == 430.0


def test_histograma_vacio_y_latencias_por_encima_del_ultimo_limite():
    assert percentil([0] * NUM_CUBETAS, 95) == 0.0
    assert percentil(histograma([400_000.0]), 50) == float(LIMITES_MS[-1])


def test_porcentaje_por_debajo_de_un_limite():
    cubetas = histograma([100.0, 1900.0, 2000.0, 4999.0, 5000.0, 7000.0, 12_000.0, 60_000.0])
    assert porcentaje_hasta(cubetas, 2000) == 37.5
    assert porcentaje_hasta(cubetas, 5000) == 62.5
    with pytest.raises(ValueError):
        porcentaje_hasta(cubetas, 1234)


def test_sumar_histogramas():
    total = sumar(histograma([100.0]), histograma([100.0, 900.0]))
    assert total == histograma([100.0, 100.0, 900.0])
    with pytest.raises(ValueError):
        sumar([1, 2, 3])

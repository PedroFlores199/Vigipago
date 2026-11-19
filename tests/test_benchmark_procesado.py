from carga.benchmark_procesado import Cronometro, ejecutar, tabla_markdown


class Lento:
    def hacer(self, valor: int) -> int:
        return valor * 2


def test_el_cronometro_mide_sin_cambiar_el_resultado():
    cronometro = Cronometro(Lento())
    assert cronometro.hacer(4) == 8
    assert cronometro.segundos > 0


def test_benchmark_del_procesado_de_un_lote():
    informe = ejecutar(
        clientes=60, tps=30, tamanos=[5, 10], repeticiones=2, historial=3, ruta_modelo=None
    )
    assert [fila["transacciones_por_lote"] for fila in informe["resultados"]] == [5, 10]
    fila = informe["resultados"][1]
    assert fila["lotes_medidos"] == 2
    assert fila["ms_por_lote"]["p50"] > 0
    assert 0 < fila["reparto_porcentaje"]["modelo"] < 100
    assert informe["parametros"]["historial_por_tarjeta"] == 3
    assert "| 10 |" in tabla_markdown(informe)

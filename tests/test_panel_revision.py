from datetime import UTC, datetime, timedelta

import pytest
from streamlit.testing.v1 import AppTest

DIA = datetime(2026, 12, 17, 12, tzinfo=UTC)


def alerta(indice: int, cliente: str, importe: float) -> dict:
    return {
        "_id": f"a{indice}",
        "fecha": DIA + timedelta(seconds=indice),
        "cliente_id": cliente,
        "estado": "PENDIENTE",
        "transaccion": {"importe": importe, "comercio": "Tienda", "ciudad": "Madrid"},
        "decision": "REVISAR",
        "motivos": ["mas_de_5_compras_en_1_minuto"],
        "puntuacion_modelo": 0.5,
    }


class OyenteFalso:
    def __init__(self, alertas: list[dict]) -> None:
        self.alertas = list(alertas)
        self.recibidas = len(alertas)

    def instantanea(self) -> list[dict]:
        return sorted(self.alertas, key=lambda a: a["fecha"], reverse=True)


def pestana_de_alertas() -> None:
    import streamlit as st

    from panel import app

    app.oyente_alertas = lambda: st.session_state["oyente_prueba"]
    app.base_mongo = lambda: st.session_state["mongo_prueba"]
    app.seccion_alertas()
    app.seccion_revision()


@pytest.fixture
def panel(mongo):
    iniciales = [alerta(1, "CLI-00001", 10.0), alerta(2, "CLI-00002", 20.0)]
    mongo["alertas"].insert_many([dict(a) for a in iniciales])
    oyente = OyenteFalso(iniciales)
    prueba = AppTest.from_function(pestana_de_alertas)
    prueba.session_state["oyente_prueba"] = oyente
    prueba.session_state["mongo_prueba"] = mongo

    def llega(nueva: dict) -> None:
        oyente.alertas.append(nueva)
        mongo["alertas"].insert_one(dict(nueva))

    prueba.run()
    assert not prueba.exception
    return prueba, llega


def boton(prueba: AppTest, texto: str):
    return next(b for b in prueba.button if b.label == texto)


def estados(mongo) -> dict:
    return {d["_id"]: d["estado"] for d in mongo["alertas"].find()}


def test_confirma_la_alerta_que_se_ve_aunque_lleguen_alertas_nuevas(panel, mongo):
    prueba, llega = panel
    prueba.selectbox[0].select("a1").run()
    llega(alerta(3, "CLI-00003", 30.0))
    prueba.run()  # el refresco de la tabla, con la alerta nueva
    assert prueba.selectbox[0].value == "a1"

    llega(alerta(4, "CLI-00004", 40.0))  # otra justo antes del clic
    boton(prueba, "Confirmar fraude").click().run()

    assert estados(mongo) == {
        "a1": "FRAUDE_CONFIRMADO",
        "a2": "PENDIENTE",
        "a3": "PENDIENTE",
        "a4": "PENDIENTE",
    }
    assert not any(o.startswith("CLI-00001") for o in prueba.selectbox[0].options)


def test_actualizar_lista_trae_las_nuevas_y_respeta_la_eleccion(panel):
    prueba, llega = panel
    prueba.selectbox[0].select("a1").run()
    llega(alerta(3, "CLI-00003", 30.0))
    prueba.run()
    assert len(prueba.selectbox[0].options) == 2

    boton(prueba, "Actualizar lista").click().run()

    assert len(prueba.selectbox[0].options) == 3
    assert prueba.selectbox[0].value == "a1"


def test_falso_positivo_marca_la_elegida_y_pasa_a_la_siguiente(panel, mongo):
    prueba, _ = panel
    prueba.selectbox[0].select("a1").run()
    boton(prueba, "Falso positivo").click().run()

    assert estados(mongo) == {"a1": "FALSO_POSITIVO", "a2": "PENDIENTE"}
    assert prueba.selectbox[0].value == "a2"
    assert [t.value for t in prueba.toast] == ["Alerta marcada como falso positivo"]

import argparse
import logging
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import precision_recall_curve

from comun.config import cargar_config
from comun.registro import configurar_logging
from entrenamiento.historico import generar_dataset, matriz_y_etiquetas, tps_de_entrenamiento
from streaming.modelo.modelo import ModeloFraude
from streaming.reglas.motor import APROBADA, BLOQUEADA, decidir

logger = logging.getLogger(__name__)

RUTA_INFORME = Path("docs/evaluacion.md")
NOMBRE_CURVA = "curva_precision_recall.svg"
ESTRATEGIAS = {
    "solo_reglas": "Solo reglas",
    "solo_modelo": "Solo modelo",
    "reglas_y_modelo": "Reglas y modelo",
}
NIVELES = {
    "alerta": "Alerta (REVISAR o BLOQUEADA)",
    "bloqueo": "Solo BLOQUEADA",
}
UMBRALES_TABLA = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)


def decisiones(
    datos: pd.DataFrame, puntuaciones: np.ndarray, umbral_revision: float, umbral_bloqueo: float
) -> pd.DataFrame:
    filas = []
    for fila, puntuacion in zip(datos.itertuples(index=False), puntuaciones, strict=True):
        filas.append(
            {
                "patron": fila.patron,
                "incidente": fila.incidente,
                "importe": float(fila.importe),
                "es_fraude": bool(fila.es_fraude),
                "puntuacion": float(puntuacion),
                "solo_reglas": decidir(
                    fila.resultados, 0.0, umbral_revision, umbral_bloqueo
                ).decision,
                "solo_modelo": decidir([], puntuacion, umbral_revision, umbral_bloqueo).decision,
                "reglas_y_modelo": decidir(
                    fila.resultados, puntuacion, umbral_revision, umbral_bloqueo
                ).decision,
            }
        )
    return pd.DataFrame(filas)


def _marcadas(resultado: pd.DataFrame, estrategia: str, nivel: str) -> pd.Series:
    if nivel == "bloqueo":
        return resultado[estrategia] == BLOQUEADA
    return resultado[estrategia] != APROBADA


def metricas(resultado: pd.DataFrame, marcadas: pd.Series) -> dict:
    fraude = resultado["es_fraude"]
    verdaderos = int((marcadas & fraude).sum())
    falsos = int((marcadas & ~fraude).sum())
    incidentes = marcadas[fraude].groupby(resultado.loc[fraude, "incidente"]).any()
    euros_fraude = resultado.loc[fraude, "importe"].sum()
    return {
        "alertas": verdaderos + falsos,
        "verdaderos_positivos": verdaderos,
        "falsos_positivos": falsos,
        "precision": verdaderos / (verdaderos + falsos) if verdaderos + falsos else 0.0,
        "recall_transacciones": verdaderos / int(fraude.sum()) if fraude.any() else 0.0,
        "recall_incidentes": float(incidentes.mean()) if len(incidentes) else 0.0,
        "recall_euros": float(resultado.loc[marcadas & fraude, "importe"].sum() / euros_fraude)
        if euros_fraude
        else 0.0,
        "legitimas_afectadas_pct": 100 * falsos / int((~fraude).sum()) if (~fraude).any() else 0.0,
    }


def comparar(resultado: pd.DataFrame) -> pd.DataFrame:
    filas = []
    for nivel in NIVELES:
        for estrategia in ESTRATEGIAS:
            valores = metricas(resultado, _marcadas(resultado, estrategia, nivel))
            filas.append({"nivel": nivel, "estrategia": estrategia, **valores})
    return pd.DataFrame(filas)


def recall_por_patron(resultado: pd.DataFrame) -> pd.DataFrame:
    fraudes = resultado[resultado["es_fraude"]]
    filas = []
    for patron, grupo in fraudes.groupby("patron"):
        fila = {
            "patron": patron,
            "incidentes": grupo["incidente"].nunique(),
            "transacciones": len(grupo),
        }
        for estrategia in ESTRATEGIAS:
            for nivel in NIVELES:
                marcadas = _marcadas(grupo, estrategia, nivel)
                fila[f"{estrategia}_{nivel}"] = float(
                    marcadas.groupby(grupo["incidente"]).any().mean()
                )
        filas.append(fila)
    return pd.DataFrame(filas)


def tabla_umbrales(resultado: pd.DataFrame, umbrales=UMBRALES_TABLA) -> pd.DataFrame:
    filas = []
    for umbral in umbrales:
        valores = metricas(resultado, resultado["puntuacion"] >= umbral)
        filas.append({"umbral": umbral, **valores})
    return pd.DataFrame(filas)


def svg_curva(resultado: pd.DataFrame, umbral_revision: float, umbral_bloqueo: float) -> str:
    precision, recall, _ = precision_recall_curve(resultado["es_fraude"], resultado["puntuacion"])
    ancho, alto, margen = 560, 400, 50

    def x(valor: float) -> float:
        return margen + valor * (ancho - 2 * margen)

    def y(valor: float) -> float:
        return alto - margen - valor * (alto - 2 * margen)

    paso = max(1, len(recall) // 400)
    puntos = " ".join(
        f"{x(r):.1f},{y(p):.1f}" for r, p in zip(recall[::paso], precision[::paso], strict=True)
    )
    partes = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{ancho}" height="{alto}" '
        f'viewBox="0 0 {ancho} {alto}" font-family="sans-serif" font-size="12">',
        f'<rect width="{ancho}" height="{alto}" fill="white"/>',
    ]
    for marca in (0.0, 0.2, 0.4, 0.6, 0.8, 1.0):
        partes += [
            f'<line x1="{x(marca):.1f}" y1="{y(0):.1f}" x2="{x(marca):.1f}" y2="{y(1):.1f}" '
            'stroke="#e5e5e5"/>',
            f'<line x1="{x(0):.1f}" y1="{y(marca):.1f}" x2="{x(1):.1f}" y2="{y(marca):.1f}" '
            'stroke="#e5e5e5"/>',
            f'<text x="{x(marca):.1f}" y="{y(0) + 16:.1f}" text-anchor="middle">{marca:.1f}</text>',
            f'<text x="{x(0) - 8:.1f}" y="{y(marca) + 4:.1f}" text-anchor="end">{marca:.1f}</text>',
        ]
    partes += [
        f'<polyline points="{puntos}" fill="none" stroke="#1f5fa8" stroke-width="2"/>',
        f'<text x="{ancho / 2:.0f}" y="{alto - 12}" text-anchor="middle">'
        "Recall (por transacción)</text>",
        f'<text x="14" y="{alto / 2:.0f}" text-anchor="middle" '
        f'transform="rotate(-90 14 {alto / 2:.0f})">Precisión</text>',
        f'<text x="{ancho / 2:.0f}" y="24" text-anchor="middle" font-size="14">'
        "Solo modelo: precisión y recall según el umbral</text>",
    ]
    for umbral, color in ((umbral_revision, "#e67e22"), (umbral_bloqueo, "#c0392b")):
        punto = metricas(resultado, resultado["puntuacion"] >= umbral)
        cx, cy = x(punto["recall_transacciones"]), y(punto["precision"])
        partes += [
            f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="5" fill="{color}"/>',
            f'<text x="{cx + 8:.1f}" y="{cy - 8:.1f}" fill="{color}">umbral {umbral:.1f}</text>',
        ]
    partes.append("</svg>")
    return "\n".join(partes) + "\n"


def _tabla_markdown(tabla: pd.DataFrame) -> str:
    columnas = list(tabla.columns)
    lineas = ["| " + " | ".join(columnas) + " |", "|" + "---|" * len(columnas)]
    for fila in tabla.itertuples(index=False):
        celdas = [f"{v:.3f}" if isinstance(v, float) else str(v) for v in fila]
        lineas.append("| " + " | ".join(celdas) + " |")
    return "\n".join(lineas)


def _comparativa_legible(comparativa: pd.DataFrame, nivel: str) -> pd.DataFrame:
    tabla = comparativa[comparativa["nivel"] == nivel].drop(columns=["nivel"])
    return tabla.assign(estrategia=tabla["estrategia"].map(ESTRATEGIAS))


def informe(
    comparativa: pd.DataFrame,
    por_patron: pd.DataFrame,
    umbrales: pd.DataFrame,
    transacciones: int,
    fraudes: int,
    parametros: dict,
) -> str:
    descripcion = ", ".join(f"{clave}={valor}" for clave, valor in parametros.items())
    incidentes = int(por_patron["incidentes"].sum())
    pocos = por_patron[por_patron["incidentes"] < 30]["patron"].tolist()
    secciones = [
        "# Evaluación de reglas y modelo",
        "Generado con `python -m entrenamiento.evaluar` sobre un histórico sintético "
        f"independiente del de entrenamiento, al mismo ritmo de compra por tarjeta que el "
        f"despliegue: {transacciones} transacciones, {fraudes} fraudulentas en {incidentes} "
        f"incidentes. Parámetros: {descripcion}.",
        "Cómo leerlo:",
        "- **Por transacción** cuenta cada cargo fraudulento por separado: una prueba de "
        "tarjeta de 8 cargos de 0,50 a 3 € pesa 8 veces. **Por incidente** cuenta cada "
        "ataque una vez, y se da por detectado si al menos uno de sus cargos se marca. "
        "**En euros** pondera cada cargo por su importe.\n"
        "- **Alerta** incluye REVISAR (en un banco, pedir una verificación extra) y "
        "BLOQUEADA; **solo BLOQUEADA** es lo que se para sin intervención.\n"
        "- Las reglas se escribieron para los mismos patrones que inyecta el generador, así "
        "que su recall aquí es circular: mide que el código hace lo que dice, no cuánto "
        "fraude real detectaría.",
        "## Comparativa: alerta (REVISAR o BLOQUEADA)",
        _tabla_markdown(_comparativa_legible(comparativa, "alerta")),
        "## Comparativa: solo BLOQUEADA",
        _tabla_markdown(_comparativa_legible(comparativa, "bloqueo")),
        "## Recall por patrón de fraude, por incidente",
        _tabla_markdown(por_patron),
    ]
    if pocos:
        secciones.append(
            f"Con menos de 30 incidentes ({', '.join(pocos)}), el recall de ese patrón no "
            "permite sacar conclusiones."
        )
    secciones += [
        "## Umbral del modelo",
        f"![Curva de precisión y recall del modelo]({NOMBRE_CURVA})",
        "Solo modelo, alerta si la puntuación llega al umbral. Los umbrales por defecto son "
        f"{parametros.get('umbral_revision')} para revisar y {parametros.get('umbral_bloqueo')} "
        "para bloquear.",
        _tabla_markdown(umbrales),
    ]
    return "\n\n".join(secciones) + "\n"


def main() -> None:
    config = cargar_config()
    configurar_logging(config.nivel_log)
    parser = argparse.ArgumentParser(description="Compara reglas, modelo y combinación")
    parser.add_argument("--clientes", type=int, default=500)
    parser.add_argument("--dias", type=float, default=2.0)
    parser.add_argument("--tps-despliegue", type=float, default=config.tps)
    parser.add_argument("--clientes-despliegue", type=int, default=config.clientes)
    parser.add_argument("--tps-medio", type=float, default=None)
    parser.add_argument("--semilla", type=int, default=2026)
    parser.add_argument("--modelo", default=config.modelo_ruta)
    parser.add_argument("--salida", default=str(RUTA_INFORME))
    args = parser.parse_args()

    modelo = ModeloFraude.cargar(args.modelo)
    tps_medio = args.tps_medio or tps_de_entrenamiento(
        args.clientes, args.tps_despliegue, args.clientes_despliegue
    )
    datos = generar_dataset(args.clientes, args.dias, tps_medio, args.semilla)
    x, y = matriz_y_etiquetas(datos)
    resultado = decisiones(datos, modelo.puntuar(x), config.umbral_revision, config.umbral_bloqueo)
    comparativa = comparar(resultado)
    por_patron = recall_por_patron(resultado)
    umbrales = tabla_umbrales(resultado)
    parametros = {
        "clientes": args.clientes,
        "dias": args.dias,
        "tps_medio": round(tps_medio, 2),
        "semilla": args.semilla,
        "umbral_revision": config.umbral_revision,
        "umbral_bloqueo": config.umbral_bloqueo,
    }
    salida = Path(args.salida)
    salida.parent.mkdir(parents=True, exist_ok=True)
    salida.write_text(
        informe(comparativa, por_patron, umbrales, len(datos), int(y.sum()), parametros),
        encoding="utf-8",
    )
    curva = salida.parent / NOMBRE_CURVA
    curva.write_text(
        svg_curva(resultado, config.umbral_revision, config.umbral_bloqueo), encoding="utf-8"
    )
    logger.info("Comparativa:\n%s", comparativa.to_string(index=False))
    logger.info("Recall por patrón e incidente:\n%s", por_patron.to_string(index=False))
    logger.info("Informe escrito en %s y curva en %s", salida, curva)


if __name__ == "__main__":
    main()

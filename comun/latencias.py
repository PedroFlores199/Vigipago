from bisect import bisect_left
from collections.abc import Iterable, Sequence

LIMITES_MS: tuple[int, ...] = (
    *range(50, 1000, 50),
    *range(1000, 3000, 100),
    *range(3000, 5000, 250),
    *range(5000, 10_000, 1000),
    10_000,
    15_000,
    20_000,
    30_000,
    60_000,
    120_000,
    300_000,
)
NUM_CUBETAS = len(LIMITES_MS) + 1


def cubeta(latencia_ms: float) -> int:
    return bisect_left(LIMITES_MS, latencia_ms)


def histograma(latencias_ms: Iterable[float]) -> list[int]:
    cubetas = [0] * NUM_CUBETAS
    for latencia in latencias_ms:
        cubetas[cubeta(latencia)] += 1
    return cubetas


def sumar(*histogramas: Sequence[int]) -> list[int]:
    total = [0] * NUM_CUBETAS
    for cubetas in histogramas:
        if len(cubetas) != NUM_CUBETAS:
            raise ValueError(f"Se esperaban {NUM_CUBETAS} cubetas y hay {len(cubetas)}")
        for indice, cuenta in enumerate(cubetas):
            total[indice] += int(cuenta)
    return total


def percentil(cubetas: Sequence[int], cuantil: float, maximo_ms: float | None = None) -> float:
    total = sum(cubetas)
    if total == 0:
        return 0.0
    objetivo = cuantil / 100 * total
    acumulado = 0
    for indice, cuenta in enumerate(cubetas):
        if cuenta and acumulado + cuenta >= objetivo:
            inferior = LIMITES_MS[indice - 1] if indice else 0.0
            if indice == len(LIMITES_MS):
                valor = float(inferior)
            else:
                valor = inferior + (LIMITES_MS[indice] - inferior) * (objetivo - acumulado) / cuenta
            return round(min(valor, maximo_ms) if maximo_ms is not None else valor, 1)
        acumulado += cuenta
    return float(LIMITES_MS[-1])


def porcentaje_hasta(cubetas: Sequence[int], limite_ms: int) -> float:
    if limite_ms not in LIMITES_MS:
        raise ValueError(f"{limite_ms} ms no es un límite de cubeta")
    total = sum(cubetas)
    if total == 0:
        return 0.0
    return round(100 * sum(cubetas[: LIMITES_MS.index(limite_ms) + 1]) / total, 3)

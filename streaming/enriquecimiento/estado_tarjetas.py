from bisect import bisect_left, insort
from collections import defaultdict
from datetime import datetime

from comun.features import EstadoTarjeta
from comun.tiempo import a_epoch_ms, desde_epoch_ms, desde_iso

MINUTO_MS = 60_000
DIA_MS = 86_400_000
MAX_COMPRAS_HISTORIAL = 100


def clave_historial(tarjeta_id: str) -> str:
    return f"tarjeta:{tarjeta_id}:historial"


def clave_rafaga(tarjeta_id: str) -> str:
    return f"tarjeta:{tarjeta_id}:rafaga"


def clave_bloqueadas(tarjeta_id: str) -> str:
    return f"tarjeta:{tarjeta_id}:bloqueadas"


def _miembro(transaccion: dict) -> str:
    return "|".join(
        (
            transaccion["id_transaccion"],
            f"{float(transaccion['importe']):.2f}",
            f"{float(transaccion['lat']):.6f}",
            f"{float(transaccion['lon']):.6f}",
        )
    )


def _texto(valor) -> str:
    return valor.decode("utf-8") if isinstance(valor, bytes) else valor


def resumir_historial(
    miembros,
    id_transaccion: str,
    ts: int,
    rafaga_detectada: bool = False,
    bloqueadas: frozenset[str] = frozenset(),
) -> EstadoTarjeta:
    compras_minuto = 0
    gasto = 0.0
    anterior: tuple[float, str, float, float] | None = None
    for miembro, puntuacion in miembros:
        texto = _texto(miembro)
        identificador, importe, lat, lon = texto.split("|")
        if identificador == id_transaccion:
            continue
        if puntuacion >= ts - MINUTO_MS:
            compras_minuto += 1
        if identificador in bloqueadas:
            continue
        gasto += float(importe)
        if anterior is None or (puntuacion, texto) > anterior[:2]:
            anterior = (puntuacion, texto, float(lat), float(lon))
    return EstadoTarjeta(
        ultima_lat=anterior[2] if anterior else None,
        ultima_lon=anterior[3] if anterior else None,
        ultima_fecha=desde_epoch_ms(int(anterior[0])) if anterior else None,
        compras_ultimo_minuto=compras_minuto,
        gasto_24h=round(gasto, 2),
        rafaga_detectada=rafaga_detectada,
    )


class EstadoTarjetasRedis:
    def __init__(
        self,
        cliente,
        ttl_historial_s: int,
        ttl_rafaga_s: int,
        max_compras: int = MAX_COMPRAS_HISTORIAL,
    ) -> None:
        self._cliente = cliente
        self._ttl_historial_s = ttl_historial_s
        self._ttl_rafaga_s = ttl_rafaga_s
        self._max_compras = max_compras

    def leer(self, tarjeta_id: str, fecha: datetime, id_transaccion: str) -> EstadoTarjeta:
        ts = a_epoch_ms(fecha)
        tuberia = self._cliente.pipeline(transaction=False)
        tuberia.zrangebyscore(clave_historial(tarjeta_id), ts - DIA_MS, ts, withscores=True)
        tuberia.zrangebyscore(clave_bloqueadas(tarjeta_id), ts - DIA_MS, ts)
        tuberia.exists(clave_rafaga(tarjeta_id))
        historial, bloqueadas, rafaga = tuberia.execute()
        return resumir_historial(
            historial, id_transaccion, ts, bool(rafaga), frozenset(map(_texto, bloqueadas))
        )

    def registrar(self, transaccion: dict, bloqueada: bool = False) -> None:
        tarjeta_id = transaccion["tarjeta_id"]
        clave = clave_historial(tarjeta_id)
        ts = a_epoch_ms(desde_iso(transaccion["fecha_hora"]))
        tuberia = self._cliente.pipeline(transaction=False)
        tuberia.zadd(clave, {_miembro(transaccion): ts})
        tuberia.zremrangebyscore(clave, "-inf", f"({ts - DIA_MS}")
        tuberia.zremrangebyrank(clave, 0, -self._max_compras - 1)
        tuberia.expire(clave, self._ttl_historial_s)
        clave_b = clave_bloqueadas(tarjeta_id)
        if bloqueada:
            tuberia.zadd(clave_b, {transaccion["id_transaccion"]: ts})
            tuberia.zremrangebyscore(clave_b, "-inf", f"({ts - DIA_MS}")
            tuberia.zremrangebyrank(clave_b, 0, -self._max_compras - 1)
            tuberia.expire(clave_b, self._ttl_historial_s)
        else:
            tuberia.zrem(clave_b, transaccion["id_transaccion"])
        tuberia.execute()

    def marcar_rafaga(self, tarjeta_id: str) -> None:
        self._cliente.set(clave_rafaga(tarjeta_id), 1, ex=self._ttl_rafaga_s)


class EstadoTarjetasMemoria:
    def __init__(self, max_compras: int = MAX_COMPRAS_HISTORIAL) -> None:
        self._compras: dict[str, list[tuple]] = defaultdict(list)
        self._ids: dict[str, set[str]] = defaultdict(set)
        self._bloqueadas: dict[str, set[str]] = defaultdict(set)
        self._max_compras = max_compras

    def leer(self, tarjeta_id: str, fecha: datetime, id_transaccion: str) -> EstadoTarjeta:
        ts = a_epoch_ms(fecha)
        compras = self._compras.get(tarjeta_id, [])
        ventana = compras[bisect_left(compras, (ts - DIA_MS,)) : bisect_left(compras, (ts + 1,))]
        bloqueadas = self._bloqueadas.get(tarjeta_id, set())
        compras_minuto = 0
        gasto = 0.0
        anterior = None
        for puntuacion, _, identificador, importe, lat, lon in ventana:
            if identificador == id_transaccion:
                continue
            if puntuacion >= ts - MINUTO_MS:
                compras_minuto += 1
            if identificador in bloqueadas:
                continue
            gasto += importe
            anterior = (puntuacion, lat, lon)
        return EstadoTarjeta(
            ultima_lat=anterior[1] if anterior else None,
            ultima_lon=anterior[2] if anterior else None,
            ultima_fecha=desde_epoch_ms(int(anterior[0])) if anterior else None,
            compras_ultimo_minuto=compras_minuto,
            gasto_24h=round(gasto, 2),
        )

    def registrar(self, transaccion: dict, bloqueada: bool = False) -> None:
        tarjeta_id = transaccion["tarjeta_id"]
        identificador = transaccion["id_transaccion"]
        compras = self._compras[tarjeta_id]
        ids = self._ids[tarjeta_id]
        ts = a_epoch_ms(desde_iso(transaccion["fecha_hora"]))
        if identificador not in ids:
            texto = _miembro(transaccion)
            _, importe, lat, lon = texto.split("|")
            insort(compras, (ts, texto, identificador, float(importe), float(lat), float(lon)))
            ids.add(identificador)
        if bloqueada:
            self._bloqueadas[tarjeta_id].add(identificador)
        else:
            self._bloqueadas[tarjeta_id].discard(identificador)
        sobrantes = max(bisect_left(compras, (ts - DIA_MS,)), len(compras) - self._max_compras)
        for compra in compras[:sobrantes]:
            ids.discard(compra[2])
            self._bloqueadas[tarjeta_id].discard(compra[2])
        del compras[:sobrantes]

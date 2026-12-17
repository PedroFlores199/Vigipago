# Detección de fraude en tiempo real

[![CI](https://github.com/PedroFlores199/fraude-tiempo-real/actions/workflows/ci.yml/badge.svg)](https://github.com/PedroFlores199/fraude-tiempo-real/actions/workflows/ci.yml)

Sistema de streaming de punta a punta que decide, para cada pago con tarjeta, si se aprueba, se revisa o se bloquea. Un generador envía transacciones a Kafka, Spark Structured Streaming las enriquece con el perfil del cliente (MongoDB) y con sus variables recientes (Redis), aplica cuatro reglas y un modelo de ML, guarda las alertas en MongoDB y publica las métricas en PostgreSQL para Grafana. Un panel en Streamlit recibe las alertas por empuje mediante change streams y permite a los analistas confirmarlas o descartarlas. Cada noche, Airflow reentrena el modelo con ese feedback.

## Arquitectura

```mermaid
flowchart LR
    G["Generador<br/>(50-500 TPS)"] -->|transacciones| K[("Kafka")]
    G -->|verdad del fraude| ME[("MongoDB<br/>etiquetas")]
    K --> S["Spark Structured Streaming"]
    MC[("MongoDB<br/>clientes")] -->|perfil cacheado| S
    R[("Redis<br/>variables por tarjeta")] <-->|lectura y actualización| S
    S -->|mensajes rotos| KE[("Kafka<br/>errores")]
    S -->|todas las decisiones| KD[("Kafka<br/>decisiones")]
    S -->|alertas| MA[("MongoDB<br/>alertas")]
    S -->|ráfagas por ventana| MR[("MongoDB<br/>rafagas")]
    S -->|métricas cada 10 s| P[("PostgreSQL")]
    P --> GR["Grafana"]
    MA -->|change streams| PA["Panel Streamlit"]
    MA --> API["API FastAPI"]
    PA -->|confirmar o descartar| MA
    MA -->|feedback| AF["Airflow<br/>reentreno nocturno"]
    AF -->|modelo nuevo| S
```

## Estructura

```
fraude-tiempo-real/
├── comun/              # configuración, esquema, features y utilidades compartidas
├── esquema/            # JSON Schema del mensaje de Kafka (único sitio)
├── generador/          # perfiles en MongoDB y productor de Kafka
├── streaming/          # Spark Structured Streaming
│   ├── reglas/         # funciones puras, una por regla, y motor de decisión
│   ├── enriquecimiento/  # caché de perfiles (MongoDB) y variables de tarjeta (Redis)
│   └── modelo/         # modelo calibrado y predictor con recarga en caliente
├── entrenamiento/      # histórico sintético, entrenamiento, evaluación y reentreno
├── panel/              # Streamlit con change streams
├── api/                # FastAPI sobre alertas, clientes, informes y métricas
├── grafana/            # datasource y tablero provisionados
├── mongo/              # JSON Schema de las colecciones e inicialización (índices, TTL)
├── postgres/           # tabla de métricas y base de datos de Airflow
├── dags/               # reentreno nocturno
├── carga/              # prueba de carga y comparativa Redis frente a MongoDB
├── docker/             # imágenes de la aplicación, de Spark y de Airflow
├── docs/               # informes generados
├── requirements/       # dependencias por componente
├── tests/
├── docker-compose.yml
└── README.md
```

## Arranque

Requisitos: Docker con Docker Compose v2 y unos 8 GB de memoria para los contenedores.

```bash
docker compose up -d --build
```

Ese comando levanta todo y lo deja funcionando sin pasos manuales:

1. Kafka en modo KRaft y `kafka-init`, que crea los topics `transacciones` (6 particiones), `errores` y `decisiones`.
2. MongoDB como réplica de un nodo. El healthcheck inicia el replica set y `mongo-init` aplica los validadores JSON Schema y los índices de `mongo/init.js`.
3. Redis, PostgreSQL (con la tabla `metricas` y una base de datos aparte para Airflow) y Grafana con el tablero ya cargado.
4. `perfiles` carga 10.000 clientes (`CLIENTES`) y `entrenamiento-inicial` entrena el primer modelo si no existe o si se entrenó para otro ritmo de compras.
5. `streaming` (Spark 3.5 con Java 17), `generador` (100 TPS por defecto), `api`, `panel` y Airflow.

| Servicio | URL | Acceso |
|---|---|---|
| Panel de alertas | http://localhost:8501 | — |
| API (OpenAPI) | http://localhost:8000/docs | — |
| Grafana | http://localhost:3000 | admin / admin |
| Airflow | http://localhost:8080 | admin / admin |
| Spark UI | http://localhost:4040 | — |

Las credenciales, los umbrales y el ritmo del generador se cambian copiando `.env.example` a `.env` antes de arrancar. Por ejemplo, `TPS=300 docker compose up -d generador` cambia el ritmo sin tocar el resto.

### Ejecución desde el host

Los puertos de Kafka (9092), MongoDB (27017), Redis (6379) y PostgreSQL (5433) quedan publicados, y Kafka anuncia un listener externo en `localhost:9092`. Los valores por defecto de `comun/config.py` coinciden con `.env.example`, así que los scripts funcionan desde el host sin configuración adicional:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements/dev.txt
python -m generador.productor --tps 200 --hora-inicio 03:00
```

La URI de MongoDB del host lleva `directConnection=true` porque el replica set anuncia el nombre interno `mongodb:27017`. La opción `--hora-inicio` desplaza el reloj simulado para provocar el patrón de compras de madrugada fuera de esa franja horaria.

## Flujo de una transacción

1. **Esquema único.** `esquema/transaccion.json` define el mensaje. El productor valida con `jsonschema`. En Spark, el `StructType` y todas las comprobaciones (campos obligatorios, tipos, enumeraciones, patrones, rangos y fechas) se derivan de ese fichero en `streaming/esquema_spark.py`, sin duplicarlo.
2. **Cola de errores.** Lo que no cumple el esquema (JSON roto, campos que faltan o sobran, tipos o valores no válidos) se publica en el topic `errores` con el mensaje original, el motivo, la partición y el offset.
3. **Enriquecimiento por partición.** `mapInPandas` procesa cada partición de Kafka con una conexión a Redis y otra a MongoDB por proceso de Python. Nunca se hace `collect()` del lote en el driver. El perfil sale de una caché que se precarga al arrancar y refresca cada entrada a los 5 minutos.
4. **Variables en Redis.** Se leen el historial de la tarjeta de las últimas 24 h, sus compras bloqueadas y la marca de ráfaga, se calculan las features con `comun/features.py` y, cuando ya hay decisión, se registra la compra junto con ella. Si una tarjeta tiene varias compras en el mismo lote, se procesan por rondas (la primera de cada tarjeta, luego la segunda…), de modo que cada compra ve la decisión de la anterior y el modelo sigue puntuando cada ronda de una vez.
5. **Reglas y modelo.** Las cuatro reglas son funciones puras `(transacción, features, perfil) → resultado | None`. El modelo puntúa de 0 a 1 todas las transacciones del lote a la vez.
6. **Decisión.** Cada transacción sale con `APROBADA`, `REVISAR` o `BLOQUEADA` y su lista de motivos. Todas las decisiones se publican en el topic `decisiones`, que es lo que consumiría la pasarela de pagos, y las que no son `APROBADA` se guardan como alerta.
7. **Ventanas con watermark.** Una segunda consulta cuenta las compras por tarjeta en ventanas de 1 minuto que avanzan cada 10 s sobre la hora del evento, con un watermark de 2 minutos y estado en RocksDB. Las ventanas con más de 5 compras se guardan en `rafagas` y marcan la tarjeta en Redis durante 10 minutos, de modo que las compras siguientes se bloquean aunque hayan llegado desordenadas.
8. **Métricas.** Cada 10 s se escribe en PostgreSQL una fila con las transacciones por segundo, el porcentaje de bloqueadas y revisadas y la latencia de decisión: media, máxima, p50, p95 y p99, y el histograma completo. La latencia de cada decisión va desde que el productor envía el mensaje (timestamp de Kafka) hasta que el streaming la decide. Cada micro-lote la agrupa en cubetas fijas, de 50 ms por debajo de 1 s, de 100 ms hasta 3 s y más anchas después (`comun/latencias.py`), y los histogramas de varias ventanas se pueden sumar para sacar los percentiles de cualquier intervalo.

Las tres consultas (`errores`, `decisiones` y `ventanas`) tienen su propio checkpoint en `CHECKPOINT_DIR`, así que tras un reinicio continúan desde el último offset confirmado.

## Generador

`generador/perfiles.py` crea los clientes de forma determinista (`CLI-00000`, `CLI-00001`…): el cliente *n* es siempre el mismo, lo que permite ampliar la población sin cambiar los existentes. Hay dos tipos con campos distintos en el mismo documento:

- **Particular:** `nombre`, `apellidos`, `edad`, `ocupacion`.
- **Empresa:** `razon_social`, `cif`, `sector`, `num_empleados`, `persona_contacto`.

Ambos llevan anidados sus tarjetas, sus comercios frecuentes, sus categorías habituales con el gasto medio y las compras al mes, y su horario típico.

`generador/transacciones.py` produce el tráfico normal y estos patrones de fraude (1,5 % por defecto):

| Patrón | Qué genera |
|---|---|
| `viaje_imposible` | Una compra legítima en la ciudad del cliente y, entre 3 y 20 minutos después, otra con la misma tarjeta en una ciudad a más de 350 km |
| `prueba_tarjeta` | De 6 a 10 compras online de 0,50 € a 3 € en menos de 45 s en un comercio que el cliente no usa |
| `importe_desproporcionado` | Una compra de 10 a 14 veces el gasto medio del cliente en esa categoría |
| `madrugada_inusual` | Entre las 0:00 y las 6:00 (hora de Madrid), una compra en una categoría y un comercio que el cliente no usa |

- **Fraude sin truncar.** La tasa de fraude se acumula entre intervalos, de modo que también se respeta a 50 TPS.
- **Mensajes tardíos.** Un 3 % de los mensajes se envía entre 5 y 150 s tarde, conservando su hora original. Llegan desordenados y algunos superan el watermark.
- **Etiquetas aparte.** La etiqueta de fraude no viaja en el mensaje: se guarda en la colección `etiquetas` para poder medir después la precisión real.
- **Mensajes rotos.** Con `--tasa-mensajes-rotos 0.01` se envían mensajes defectuosos para comprobar la cola de errores.

**Tamaño de la población.** Para que el tráfico normal no dispare la regla de frecuencia, una tarjeta no repite compra normal antes de `INTERVALO_MINIMO_TARJETA_S` (15 s). Así nunca supera 5 compras en un minuto. Además, tras un fraude la tarjeta queda bloqueada desde el primer cargo hasta 15 minutos después del último. Por la ley de Little, cada TPS de tráfico tiene ocupadas 15 tarjetas por el intervalo y otras 5,9 bloqueadas por fraude (en la madrugada, la franja con más incidentes), 20,9 en total (`tarjetas_ocupadas_por_tps` en `generador/transacciones.py`):

| | Valor |
|---|---|
| 1.000 clientes | 2.137 tarjetas, 2,14 por cliente |
| TPS que admiten 1.000 clientes (2.137 / 20,9) | 102 |
| TPS que admiten 10.000 clientes, los de Docker (21.405 / 20,9) | 1.024 |
| Tarjetas necesarias para 500 TPS (500 × 20,9) | 10.452 |
| Clientes necesarios para 500 TPS (con un 20 % de margen) | 5.870 |

Si al elegir tarjeta al azar no encuentra una libre, el generador recorre todas antes de reutilizar una ocupada, así que por debajo de esa capacidad ninguna compra normal incumple el intervalo (hay un test al 95 % de la capacidad). Docker carga 10.000 clientes aunque con 5.000 ya cabrían 100 TPS: el motivo es el ritmo de compra de cada tarjeta, que se explica en «Modelo». El productor avisa si la población se queda corta, y `carga/prueba_carga.py` amplía la colección `clientes` automáticamente antes de empezar.

## Reglas y decisión

| Regla | Condición | Gravedad | Datos |
|---|---|---|---|
| Frecuencia | Más de 5 compras de la tarjeta en el último minuto, o ráfaga detectada por la ventana | alta | Redis |
| Viaje imposible | Más de 300 km respecto a la compra anterior en menos de 30 minutos | alta | Redis |
| Importe inusual | Más de 5 veces el gasto medio del cliente en esa categoría | media | Perfil en MongoDB |
| Comportamiento | Comercio no habitual **y** categoría no habitual **y** fuera del horario típico | media | Perfil en MongoDB |

La decisión combina reglas y modelo (`streaming/reglas/motor.py`). La puntuación del modelo es una probabilidad calibrada: `UMBRAL_REVISION` vale 0,3 y `UMBRAL_BLOQUEO` vale 0,6.

| Decisión | Cuándo |
|---|---|
| `BLOQUEADA` | Una regla alta, dos medias, una media junto con una puntuación de revisión, o una puntuación de bloqueo |
| `REVISAR` | Una regla media sola, o una puntuación entre los dos umbrales |
| `APROBADA` | Ninguno de los casos anteriores |

## Redis como feature store

| Clave | Tipo | Contenido | TTL |
|---|---|---|---|
| `tarjeta:{id}:historial` | sorted set | Compras de las últimas 24 h, como mucho las 100 más recientes, con la hora del evento como puntuación y `id\|importe\|lat\|lon` como miembro | 25 h |
| `tarjeta:{id}:bloqueadas` | sorted set | Identificadores de las compras de las últimas 24 h que se bloquearon | 25 h |
| `tarjeta:{id}:rafaga` | string | Marca que pone la ventana de Spark cuando hay más de 5 compras en un minuto | 10 min |

Una sola lectura en pipeline devuelve la última ubicación y su hora, las compras del último minuto y el gasto de 24 h.

- **Compras bloqueadas.** No se cobraron, así que no cuentan como última ubicación ni como gasto. Sí cuentan como intentos para la regla de frecuencia. Sin esto, tras un viaje imposible bloqueado la siguiente compra del titular en su ciudad se comparaba con la ubicación del estafador y también se bloqueaba (hay un test con la vuelta a casa 16 minutos después).

- **Desorden y reintentos.** La compra anterior es la de hora de evento inmediatamente anterior, excluida la propia transacción. Por eso los mensajes desordenados y los reintentos de Spark no corrompen el estado.
- **Escrituras idempotentes.** `ZADD` del mismo miembro no cambia nada.
- **Memoria acotada.** Cada tarjeta guarda como mucho sus 100 compras más recientes (`MAX_COMPRAS_HISTORIAL`), así que la memoria y el coste de cada lectura no crecen con el tráfico. Sin ese tope, el historial guardaba todas las compras de 24 h: a 100 TPS son 8,6 millones, y solo los textos de los miembros (unos 62 bytes cada uno) ya pasan de los 512 MB de Redis. Con un ritmo real de unas pocas compras al día el tope no se alcanza; al ritmo del simulador, el gasto de 24 h pasa a ser el de esas 100 compras, igual en el entrenamiento que en el streaming porque los dos usan el mismo tope.
- **Sin expulsiones silenciosas.** Redis arranca con `maxmemory-policy noeviction`: si aun así se llenara, rechaza las escrituras y el streaming falla de forma visible y se reanuda desde el checkpoint, en vez de expulsar marcas de ráfaga o historiales sin avisar y decidir con datos incompletos.

**Por qué Redis y no MongoDB para estas variables.**

- **Lectura.** Se consultan en cada transacción, cientos de veces por segundo, y su lectura forma parte del tiempo de cada decisión. Redis las sirve desde memoria en un solo viaje de red, con estructuras pensadas para ventanas deslizantes (sorted sets con rangos por puntuación).
- **Escritura.** Cada compra añade una entrada y recorta lo que tiene más de 24 h; en MongoDB eso sería una actualización de documento con índices y journal.
- **Caducidad.** Los TTL de Redis son exactos y a nivel de clave, mientras que el monitor TTL de MongoDB pasa cada 60 s.

Los datos son efímeros y reconstruibles, así que no necesitan la durabilidad de MongoDB. `carga/benchmark_lecturas.py` mide las dos opciones con la misma información.

## MongoDB

| Colección | Contenido | Índices |
|---|---|---|
| `clientes` | Un documento por cliente con tarjetas, comercios, categorías y horario anidados | `ciudad`, `tipo`, `tarjetas.tarjeta_id` (único) |
| `alertas` | Transacción completa, motivos, detalle de cada regla, puntuación, features, foto del perfil en ese momento, estado y latencia | `{estado, fecha}`, `{cliente_id, fecha}`, `{motivos, fecha}`, TTL de 30 días sobre `descartada_en` |
| `etiquetas` | Verdad del generador (solo fraudes) | TTL de 7 días |
| `rafagas` | Ventanas con más de 5 compras | `{tarjeta_id, ventana_inicio}`, TTL de 7 días |

- **Documentos anidados.** La decisión necesita el perfil entero de una vez y no se consulta por partes. Con un único documento por cliente basta una lectura por `_id`, sin joins, y la caché guarda un objeto ya listo. Las tarjetas, categorías y comercios de un cliente están acotados y no se comparten con otros clientes, que es el caso ideal para anidar. Las alertas sí van en su propia colección porque crecen sin límite, tienen su propio ciclo de vida (estados y TTL) y se consultan por fecha y estado.
- **Esquema flexible con control.** `mongo/esquemas/clientes.json` exige los campos comunes y usa `oneOf` para obligar a que un particular tenga sus campos y una empresa los suyos. Las alertas también tienen validador. Los mismos ficheros se usan en los tests para validar los documentos que produce el código.
- **TTL de descartadas.** Al marcar una alerta como `FALSO_POSITIVO` se fija `descartada_en`, y el índice TTL la elimina 30 días después. Si se vuelve a marcar como fraude, el campo se quita y la alerta ya no caduca.
- **Informes con aggregation pipeline** (`comun/informes.py`, expuestos en la API y en el panel):
  - Alertas por motivo y día: `$match`, `$unwind`, `$group` por día (UTC) y motivo.
  - Porcentaje de falsos positivos por regla: `$match`, `$unwind`, `$group`, `$project`.
  - Precisión real por motivo: `$lookup` contra `etiquetas`, `$unwind`, `$group`.

  Los dos últimos miran solo los últimos 7 días, o desde el parámetro `desde` de la API. Las etiquetas caducan a los 7 días y las alertas descartadas a los 30, mientras que las confirmadas no caducan: sin ese límite, el porcentaje de falsos positivos bajaría solo con el tiempo y las alertas antiguas parecerían falsos positivos al no encontrar su etiqueta.
- **Change streams.** Requieren réplica, por eso MongoDB arranca con `--replSet`. El panel abre `watch()` en un hilo con `fullDocument: updateLookup` y guarda el token para reanudar si se corta la conexión. Las alertas nuevas y los cambios de estado llegan por empuje, sin consultar MongoDB periódicamente. La interfaz solo vuelve a pintar el búfer en memoria cada 2 s.

## Modelo

- **Mismas features en entrenamiento y servicio.** `comun/features.py` calcula las features en el streaming y en el entrenamiento, así que no hay diferencias entre ambos.
- **Histórico de entrenamiento.** Se genera con el mismo generador: 2 días, 200 clientes, curva de actividad diaria y estado de tarjeta simulado con `EstadoTarjetasMemoria`, que replica la semántica de Redis (un test lo comprueba). En el histórico se marcan como bloqueadas las compras que bloquean las reglas; las que bloquearía el modelo solo se conocen al servir.
- **Mismo ritmo de compra que el despliegue.** Varias features dependen de cada cuánto compra una tarjeta (minutos desde la anterior, velocidad, compras en el último minuto, gasto de 24 h), y ese ritmo es TPS / tarjetas. El histórico se genera con el TPS medio que da a sus 200 clientes el mismo ritmo por tarjeta que `TPS` y `CLIENTES` dan al despliegue: con 100 TPS y 10.000 clientes, una compra por tarjeta cada 214 s, unos 2 TPS de media en el histórico. Simular los 10.000 clientes a 100 TPS durante 2 días serían 17 millones de transacciones. Antes se entrenaba a 1 TPS con 1.000 clientes (una compra por tarjeta cada 36 minutos) mientras Docker iba a 100 TPS con esos mismos 1.000 clientes (una cada 21 s); un test comprueba que ahora el tiempo entre compras del histórico se parece al del despliegue. Si el modelo guardado se entrenó para otro ritmo, `entrenamiento-inicial` lo vuelve a entrenar.
- **Por qué 10.000 clientes en Docker.** El ritmo por tarjeta cambia mucho lo que aprende el modelo. Con el código de este repo, 200 clientes de entrenamiento y validando al mismo ritmo, la precisión media de validación fue de 0,23 con una compra por tarjeta cada 43 s (el ritmo de 100 TPS con 2.000 clientes), 0,67 cada 214 s (100 TPS con 10.000 clientes) y 0,71 cada 36 minutos (1 TPS con 1.000 clientes, con solo 100 fraudes en la validación). A un ritmo tan alto, una ráfaga de prueba de tarjeta deja de parecer rara. Ni siquiera cada 214 s es un ritmo real, que serían unas pocas compras al día; simularlo a 100 TPS exigiría cientos de miles de clientes.
- **Algoritmo.** Un Isolation Forest aprende el comportamiento normal y una regresión logística sobre su puntuación de anomalía la calibra como probabilidad de fraude entre 0 y 1 (`streaming/modelo/modelo.py`).
- **Validación.** `python -m entrenamiento.entrenar` usa el último 20 % del histórico como validación y guarda la precisión media, el AUC, la precisión y el recall en `modelo.metricas.json`.
- **Recarga en caliente.** El streaming recarga el modelo cuando cambia el fichero, sin reiniciar.

### Comparativa de reglas, modelo y combinación

Resultado de `python -m entrenamiento.evaluar` (`docs/evaluacion.md`) sobre 2 días sintéticos de 500 clientes que no se usaron en el entrenamiento, al ritmo de compra por tarjeta del despliegue: 850.074 transacciones y 12.751 cargos fraudulentos en 3.886 incidentes, con los umbrales por defecto. Un incidente es un ataque completo: una prueba de tarjeta son de 6 a 10 cargos, y los demás patrones, uno.

Con alerta (REVISAR o BLOQUEADA):

| Estrategia | Precisión | Recall por cargo | Recall por incidente | Recall en euros | Legítimas afectadas |
|---|---|---|---|---|---|
| Solo reglas | 1,000 | 0,572 | 0,993 | 0,996 | 0 % |
| Solo modelo | 0,589 | 0,449 | 0,341 | 0,117 | 0,48 % |
| Reglas y modelo | 0,703 | 0,741 | 0,999 | 0,998 | 0,48 % |

Solo BLOQUEADA:

| Estrategia | Precisión | Recall por cargo | Recall por incidente | Recall en euros | Legítimas afectadas |
|---|---|---|---|---|---|
| Solo reglas | 1,000 | 0,392 | 0,649 | 0,137 | 0 % |
| Solo modelo | 0,618 | 0,123 | 0,088 | 0,017 | 0,12 % |
| Reglas y modelo | 0,869 | 0,502 | 0,685 | 0,238 | 0,12 % |

- **Reglas.** Avisan de casi todos los incidentes y no tienen falsos positivos, pero es circular: están escritas para los mismos patrones que inyecta el generador. Bloquean los viajes imposibles y las pruebas de tarjeta a partir de la sexta compra; el importe desproporcionado es una regla media y solo lo mandan a revisar, por eso bloquean el 14 % de los euros.
- **Modelo.** A este ritmo de compra solo detecta bien la prueba de tarjeta (avisa en el 89 % de esos incidentes); casi no ve el importe desproporcionado (9 %) ni el viaje imposible (6 %).
- **Combinación.** Avisa en el 99,9 % de los incidentes y bloquea el 69 %, a cambio de molestar al 0,48 % de las compras legítimas, todo por el modelo.
- **Umbrales.** `docs/curva_precision_recall.svg` dibuja la curva de precisión y recall del modelo con los dos umbrales marcados. Con 0,3, el modelo solo tiene precisión 0,59 y recall 0,45 por cargo; bajarlo a 0,2 subiría el recall a 0,68 con precisión 0,51 y el doble de legítimas afectadas.
- **Antes.** La tabla anterior (precisión 0,66 y recall 0,90 por cargo) se calculó a 1 TPS. Sus 56 falsos positivos de las reglas eran todos viajes imposibles en compras legítimas que se comparaban con la ubicación de un estafador ya bloqueado, el fallo que se corrige en «Compras bloqueadas».

Son datos sintéticos: los valores sirven para comparar estrategias, no como estimación de un entorno real.

### Reentreno nocturno

El DAG `reentrenar_modelo_fraude` se ejecuta a las 3:00 (Europe/Madrid), con 2 reintentos:

1. **Exportar feedback.** Exporta las alertas revisadas por los analistas con sus features (`FRAUDE_CONFIRMADO` = 1, `FALSO_POSITIVO` = 0) a `feedback_AAAAMMDD.jsonl`.
2. **Entrenar el candidato.** Lo entrena con el histórico más el feedback de todos los ficheros diarios, que pesa 5 veces más. Si una alerta aparece en varios, vale su último estado. Así no se pierden los falsos positivos que MongoDB borra a los 30 días.
3. **Comparar.** Compara candidato y modelo en producción por precisión media sobre la misma validación: un histórico reservado más un 30 % del feedback, elegido por hash del identificador.
4. **Desplegar.** Solo despliega si el candidato mejora, con un reemplazo atómico en el volumen compartido `modelos`.

## Métricas y paneles

- **Grafana** (`grafana/dashboards/fraude.json`): muestra las transacciones por segundo, el porcentaje de bloqueos y revisiones y la latencia de decisión (p50, p95, p99 y máxima de cada ventana de 10 s), con umbrales en 2 s y 5 s. Se refresca cada 5 s.
- **Panel Streamlit:**
  - Alertas en vivo, con botones para confirmar el fraude o marcar un falso positivo. La lista de revisión se queda quieta mientras el analista elige (aunque sigan llegando alertas) y se renueva con «Actualizar lista».
  - Mapa de alertas.
  - Métricas de PostgreSQL.
  - Informes de MongoDB.
- **API:**

| Endpoint | Qué devuelve |
|---|---|
| `GET /alertas` | Alertas filtradas por fecha, estado, decisión y cliente, con paginación |
| `GET /alertas/{id}` | Una alerta |
| `PATCH /alertas/{id}/estado` | Cambia el estado de la alerta |
| `GET /clientes/{id}` | Un cliente |
| `GET /informes/alertas-por-motivo` | Alertas por motivo y día |
| `GET /informes/falsos-positivos` | Porcentaje de falsos positivos por regla |
| `GET /informes/precision` | Precisión real por motivo |
| `GET /metricas/resumen` | Resumen de las métricas de PostgreSQL de los últimos minutos: medias ponderadas por transacciones y p50, p95 y p99 de la latencia |

## Semántica de entrega

- **At-least-once de extremo a extremo.** Spark guarda los offsets de Kafka en el checkpoint y solo los confirma cuando termina el lote. Si se cae a mitad, vuelve a procesar el lote entero, por eso cada salida es idempotente o tolera duplicados.
- **Productor.** Usa `acks=all` y `enable.idempotence=true`, así que los reintentos no duplican mensajes en `transacciones`.
- **Alertas.** Hacen `upsert` con `_id = id_transaccion` y `$setOnInsert`. Un reproceso no crea duplicados ni pisa el estado que haya puesto un analista. A efectos prácticos es exactly-once.
- **Redis.** El historial es un sorted set con un miembro por transacción, así que reescribirlo no cambia nada. Las features se calculan excluyendo la propia transacción y con la compra anterior según la hora del evento, de modo que un reproceso en orden obtiene la misma decisión (hay un test para ello).
- **Topics `decisiones` y `errores`.** Pueden recibir duplicados tras un fallo. Los consumidores deben deduplicar por `id_transaccion`, como hace la prueba de carga.
- **Métricas.** Un lote reprocesado puede contarse dos veces en una ventana de 10 s, algo aceptable para métricas operativas.
- **Exactly-once estricto.** Exigiría transacciones de Kafka de extremo a extremo y sinks transaccionales. El sink de Kafka de Spark no las ofrece, y MongoDB y Redis quedarían fuera de esa transacción. Las escrituras idempotentes dan el mismo resultado observable sin coordinar una transacción entre sistemas.

## Calidad

```bash
pip install -r requirements/dev.txt
ruff check . && ruff format --check .
pytest --cov
```

- **Tests de reglas y estado.** Cada regla, el motor de decisión, las features y el estado de tarjeta se prueban con datos fabricados. Redis se sustituye por `fakeredis`, con un test de equivalencia entre Redis y la versión en memoria.
- **Tests de generador y productor.** Se comprueban los patrones de fraude, la tasa, los retrasos y el intervalo por tarjeta, y el planificador de envíos con un reloj falso.
- **Tests de MongoDB y API.** El procesado por partición, la idempotencia, la caché de perfiles, los informes, el oyente de change streams y la API se prueban contra `mongomock`.
- **Tests de Spark.** Cubren el parseo, la cola de errores, las ventanas, `mapInPandas` y el `foreachBatch` en una sesión local. El watermark se prueba en streaming, con una fuente de ficheros y dos micro-lotes: los eventos más viejos que el watermark no se cuentan y el estado de las ventanas cerradas se borra. Otro test detiene la consulta y la relanza con el mismo checkpoint: no se repite ni se pierde ningún lote. Después borra la confirmación del último lote para simular una caída justo después de escribir: el lote se rehace y las alertas y el historial de Redis no cambian. Para no depender de Arrow, ese test aplica `procesar_lote` dentro de `foreachBatch` en vez de en `mapInPandas`. Spark 3.5 necesita Java 17: con Java 21 Arrow falla y el test de `mapInPandas` se omite.
- **Tests del modelo.** Cubren el entrenamiento, la calibración, el guardado, la recarga en caliente, la evaluación, el reentreno y que el histórico compre al mismo ritmo por tarjeta que el despliegue.
- **Tests de latencia.** Cubren las cubetas y los percentiles frente a los exactos, el agregado en Spark, la suma de ventanas de PostgreSQL, el resumen de la API, que las consultas de Grafana usen columnas que existen y el benchmark del micro-lote.
- **CI.** GitHub Actions (`.github/workflows/ci.yml`) instala `requirements/dev.txt` con Java 17 y ejecuta `ruff` y `pytest`. Airflow no se instala en CI porque sus dependencias chocan con las del proyecto, así que el test del DAG se omite y se valida en la imagen de Airflow.

## Latencia

Hay dos medidas distintas:

- **Latencia de decisión**, la que mide el propio streaming. Para cada pago, desde que el productor lo envía a Kafka (el timestamp del mensaje) hasta que el streaming lo decide, después de puntuar su lote. Incluye la espera hasta el siguiente micro-lote (trigger de 1 s), la lectura de Kafka y el procesado; no incluye publicar la decisión en el topic `decisiones`. Se cuenta desde el envío y no desde `fecha_hora` porque esa hora se retrasa a propósito en el 3 % de los mensajes y `--hora-inicio` la desplaza: medir desde ahí mediría la simulación, no el sistema. Cada 10 s queda en PostgreSQL como histograma; Grafana pinta p50, p95 y p99, y `python -m carga.latencias` saca los percentiles de cualquier intervalo.
- **Latencia de extremo a extremo**, la de la prueba de carga. Desde que se envía cada pago hasta que su decisión llega a un consumidor del topic `decisiones`, con el reloj del mismo equipo.

### Medido en local: el procesado de un micro-lote

```bash
python -m carga.benchmark_procesado --modelo modelos/modelo.joblib
```

Mide `procesar_lote`, la función que ejecuta cada partición de Spark dentro de `mapInPandas`: features, reglas, modelo, estado de la tarjeta y escritura de alertas. Usa lotes del generador al ritmo del despliegue (100 TPS y 10.000 clientes), el modelo entrenado y 100 compras previas por tarjeta, con Redis y MongoDB en memoria (`fakeredis` y `mongomock`). **No es la latencia de un pago**: no incluye Kafka, la planificación de Spark, la conversión con Arrow ni la red hasta Redis y MongoDB.

Resultado en un Apple M2 Max con Python 3.11, 30 lotes por tamaño:

| Transacciones por lote | p50 (ms) | p95 (ms) | µs por transacción | Estado de tarjeta | Modelo |
|---|---|---|---|---|---|
| 20 | 10,6 | 14,7 | 602 | 48 % | 44 % |
| 100 | 39,0 | 59,3 | 420 | 72 % | 20 % |
| 500 | 198,4 | 223,8 | 394 | 78 % | 15 % |

A 100 TPS, con 6 particiones y un micro-lote por segundo, cada partición recibe unas 17 transacciones por lote, así que esta parte del trabajo ronda los 10 ms de cada segundo.

El micro-lote completo no se ha medido en Spark local: `mapInPandas` usa Arrow 12, que no funciona con Java 21, y es el Java del equipo donde se midió; CI y la imagen de Docker usan Java 17.

### Pendiente: extremo a extremo con el stack levantado

Las cifras de extremo a extremo necesitan Docker y todavía no están publicadas. Se obtienen así:

```bash
docker compose up -d --build
# esperar a que Grafana (http://localhost:3000) muestre métricas
docker compose stop generador
python -m carga.prueba_carga --tps 500 --duracion 300
python -m carga.latencias --minutos 10
python -m carga.benchmark_lecturas --tarjetas 10000 --lecturas 20000
```

- **`carga.prueba_carga`.** Amplía la población si hace falta, envía 500 TPS durante 5 minutos y consume el topic `decisiones`. Escribe en `carga/resultados/` la latencia de extremo a extremo (media, p50, p95, p99 y máximo), el porcentaje de decisiones por debajo de 5 s, las transacciones sin decisión y la latencia de decisión que el streaming guardó en PostgreSQL durante la prueba.
- **`carga.latencias`.** Suma los histogramas de PostgreSQL del intervalo pedido (`--minutos`, o `--desde` y `--hasta`) y calcula p50, p95, p99, máximo y el porcentaje de decisiones por debajo de 2 s y de 5 s. Vale para cualquier momento del despliegue.
- **`carga.benchmark_lecturas`.** Compara la lectura de las variables de una tarjeta en Redis (la misma lectura en pipeline que hace el streaming) con un `find_one` del documento equivalente en MongoDB.

Los resultados dependen de la máquina: al publicarlos hay que indicar la CPU, la memoria y la memoria asignada a Docker.

## Configuración

Todas las variables están en `comun/config.py` y documentadas con sus valores por defecto en `.env.example`:

| Variable | Qué controla |
|---|---|
| `TPS` | Transacciones por segundo del generador |
| `CLIENTES` | Clientes que carga `perfiles` |
| `TASA_FRAUDE` | Proporción de transacciones fraudulentas |
| `TASA_RETRASO` | Proporción de mensajes enviados tarde |
| `UMBRAL_REVISION`, `UMBRAL_BLOQUEO` | Umbrales del modelo |
| `WATERMARK` | Retraso máximo admitido en las ventanas |
| `TTL_HISTORIAL_S`, `TTL_RAFAGA_S` | Caducidad de las claves de Redis |
| `MAX_COMPRAS_HISTORIAL` | Compras que guarda como mucho el historial de cada tarjeta |
| `PERFIL_CACHE_TTL_S` | Refresco de la caché de perfiles |
| `INTERVALO_METRICAS_S` | Cada cuánto se escriben las métricas |
| `KAFKA_OFFSETS_INICIALES` | Offset de arranque: `earliest` en Docker para no perder lo enviado antes de que Spark arranque |

## Licencia

MIT

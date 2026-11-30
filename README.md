# 🦞 cEDH Card Performance — TopDeck.gg × Scryfall

[![tests](https://github.com/javierespina27/cedh-card-performance/actions/workflows/tests.yml/badge.svg)](https://github.com/javierespina27/cedh-card-performance/actions/workflows/tests.yml)

Pipeline de datos con **PySpark + Delta Lake + MLlib** que responde a una pregunta concreta:

> En los mazos de **Tymna the Weaver + Dargo, the Shipwrecker**, ¿qué cartas están asociadas a ganar más? ¿Y cuánto de eso es la carta y cuánto el jugador que la pilota?

Cruza los resultados reales de torneos de **TopDeck.gg** con los datos de cartas de **Scryfall** en una arquitectura **medallion** (Bronze → Silver → Gold), separa los torneos competitivos de los casuales y estima el efecto de cada carta **ajustado por el nivel del jugador**.

---

## Resultados clave

Datos de torneos de Commander de enero a noviembre de 2026 (instantánea del 30-11-2026; el pipeline se actualiza a diario con Airflow).

| | |
|---|---|
| Mazos Tymna/Dargo en torneos cEDH | **1.582** |
| Partidas | **7.271** |
| Winrate medio de la pareja | **20,4 %** (en mesas de 4; los empates cuentan como no-victoria) |
| Cartas con muestra suficiente para el modelo | **144** |

1. **El jugador importa más que las cartas.** El nivel del jugador (su winrate en *otros* torneos) es, con diferencia, la variable más fuerte del modelo (coef. 0,60; p ≈ 3·10⁻⁹). Un jugador que gana el 30 % en el resto de sus torneos gana con el mismo mazo alrededor de un **26 %**, frente al 20 % de un jugador medio: **unos 6 puntos**. Ninguna carta flexible mueve el winrate tanto de forma demostrable.
2. **Ninguna carta supera la corrección por comparaciones múltiples.** Sin corregir, 14 cartas parecían "significativas", más o menos las que saldrían por puro azar al evaluar cientos de cartas con un 95 % de confianza. Tras Benjamini-Hochberg (FDR 5 %), ninguna.
3. **El delta "bruto" engaña.** Varias cartas cambian mucho al descontar el nivel de quien las juega:

   | Carta | Delta bruto | Efecto ajustado | Lectura |
   |---|---|---|---|
   | Arid Mesa | +7,1 % | +2,9 % | Gran parte era efecto del jugador, no de la tierra |
   | City of Traitors | +5,3 % | +2,4 % | Más de la mitad de la ventaja la ponían los buenos jugadores que la usan |
   | Deadpool, Trading Card | −4,5 % | +0,9 % | Neutra al ajustar |
   | Tainted Pact | −3,7 % | −0,5 % | Su penalización venía de quién la jugaba |
   | Smothering Tithe | −1,7 % | +0,7 % | Cambia de signo |

4. **Hipótesis para probar en mesa** (no superan FDR, pero son las señales más consistentes):
   - **Razaketh, the Foulblooded**: +9,0 % ajustado, IC 95 % [+3,6 %, +14,4 %], q = 0,17. Su efecto *crece* al ajustar (+4,9 % en bruto), así que no se explica por el nivel de quien la juega.
   - **Peer into the Abyss**: +4,3 % [+1,1 %, +7,6 %].
   - **Mana Confluence**: −10,1 % [−18,7 %, −1,5 %], pero solo 35 mazos no la llevan y probablemente reflejan otra base de maná en conjunto.

> Las conclusiones se mantienen al añadir datos: con 1.567 mazos el coeficiente del jugador era 0,62 y tampoco había cartas significativas.
>
> Conclusión: con estos datos, afinar las últimas cartas de una lista ya optimizada tiene un efecto pequeño frente a la habilidad del jugador. Saber decirlo con rigor también es un resultado.

---

## Arquitectura

```
 TopDeck.gg API ──┐                                                       ┌─► exports/*.csv ─► Power BI
 (torneos, listas)│    ┌─────────┐     ┌──────────────┐     ┌───────────┐ │
                  ├──► │ BRONZE  │ ──► │    SILVER    │ ──► │   GOLD    │─┤
 Scryfall bulk ───┤    │ JSONL   │     │ Delta tables │     │ métricas  │ │
 (oracle_cards)   │    │ crudo   │     │ normalizadas │     │ + modelo  │ └─► notebooks
 Mi lista ────────┤    └─────────┘     └──────────────┘     │  (MLlib)  │
 (Moxfield .txt)  │                                         └───────────┘
 Alias de cartas ─┘
```

| Capa | Tablas | Contenido |
|---|---|---|
| **Bronze** | `topdeck/tournaments`, `scryfall/oracle_cards` | Respuestas de las APIs sin tocar, en JSON Lines, por mes / fecha de ingesta |
| **Silver** | `tournaments`, `standings`, `deck_cards`, `cards`, `my_deck` | Datos limpios: una fila por torneo, por jugador y torneo, por carta y mazo |
| | `tournament_competitiveness` | Índice de competitividad y clasificación cEDH / casual de cada torneo |
| **Gold** | `card_performance` | Delta bruto de cada carta con intervalos y corrección FDR |
| | `card_performance_recent`, `card_trend` | Lo mismo para los últimos 90 días y comparación con el año |
| | `card_model`, `card_model_info` | Efecto de cada carta ajustado por el nivel del jugador |
| | `pair_summary` | Mazos, winrate y conversión a top cut por mes |

---

## Almacenamiento: local o MinIO / S3

El lago (Bronze, Silver, Gold) puede vivir en una carpeta local o en un bucket compatible con S3, sin tocar el código:

| `LAKE_ROOT` | Dónde se guarda |
|---|---|
| *(vacío)* | Carpeta local `data/` |
| `s3a://cedh-lake` + `S3_ENDPOINT=http://localhost:9000` | **MinIO** (incluido en el `docker-compose`) |
| `s3a://mi-bucket` (sin `S3_ENDPOINT`) | **AWS S3** |

- **Spark** lee y escribe con el conector **S3A** (`hadoop-aws`), y las tablas Delta funcionan igual sobre S3.
- **La ingesta** (Python, sin Spark) usa **fsspec / s3fs** a través de `storage.py`. En local escribe en un temporal y renombra (nunca deja ficheros a medias); en S3 cada objeto se sube con un único PUT, que ya es atómico.
- Las entradas (`data/input`, `config/`) y los CSV para Power BI (`data/exports`) siguen siendo locales.
- `tests/test_storage.py` prueba la ingesta contra un **servidor S3 simulado** (moto), así que la CI cubre también el modo S3.

## Orquestación con Airflow

Un DAG de **Airflow 3.4** (`dags/cedh_pipeline_dag.py`) ejecuta el pipeline cada día a las 06:37 (hora de Madrid):

```
ingest_topdeck ──┐
                 ├──► silver ──► gold ──► model
ingest_scryfall ─┘
```

![DAG cedh_card_performance en Airflow](docs/airflow_dag.png)

- **Las ingestas corren en paralelo**: no dependen entre sí.
- **Cada paso de Spark es una tarea y un proceso**: la memoria de la JVM se libera entre pasos y, si falla uno, Airflow reintenta solo ese (2 reintentos con espera exponencial y timeout por tarea).
- **`max_active_runs=1`**: nunca hay dos ejecuciones escribiendo a la vez en el mismo lago. **`catchup=False`**: al activarlo no recalcula días pasados.
- **Todas las tareas son idempotentes**: relanzar una no duplica datos.
- **Entorno aislado**: el pipeline se instala en su propio entorno virtual dentro de la imagen de Airflow (`Dockerfile.airflow`), para que PySpark y Delta no entren en conflicto con las dependencias de Airflow.
- **Ligero**: modo `standalone` (servidor web, scheduler y procesador de DAGs en un contenedor) con LocalExecutor y SQLite. En producción se usaría PostgreSQL y componentes separados.
- **Validado en la CI**: un job instala Airflow 3.4 y comprueba que el DAG se importa sin errores y tiene las dependencias, el horario y los reintentos esperados.

## Metodología

### 1. ¿Torneo cEDH o casual?

TopDeck agrupa todo Commander en el formato `EDH`. Para separarlos, cada torneo recibe un **índice de competitividad**: la media de *staples* competitivos por mazo (mana rápido como Mana Vault o Chrome Mox, interacción gratis como Force of Will o Fierce Guardianship…).

En una muestra de 3.500 torneos, la distribución es claramente **bimodal**: unos 400 torneos con índice 0–2 (precons, budget, bracket 3…) y la gran mayoría entre 8 y 16. El corte se fija en **6**, y el nombre del torneo actúa como corrección: "precon", "budget", "bracket 1–3"… lo excluyen; "cEDH" lo incluye.

### 2. Delta bruto (`card_performance`)

Para cada carta X en los mazos de la pareja:

- `winrate_con` / `winrate_sin`: victorias / partidas de los mazos que llevan X y de los que no.
- **Comparación justa en el tiempo**: el grupo "sin" solo incluye torneos posteriores a la **primera aparición de X** en TopDeck. Si no, una carta nueva se compararía con mazos que no podían llevarla.
- **Muestra mínima** en ambos grupos: ≥ 30 mazos con y sin la carta, y ≥ 10 jugadores distintos. Esto descarta las cartas que lleva casi todo el mundo (no hay grupo "sin") y las que solo juega una persona.
- Intervalo de **Wilson** para el winrate y aproximación normal para el delta.
- **Benjamini-Hochberg** sobre todas las cartas comparables: `significativo` exige q < 0,05.

### 3. Modelo ajustado por el jugador (`card_model`)

Una carta que solo juegan los mejores parecerá buena aunque no aporte nada. Para separarlo, una **regresión logística binomial** (`GeneralizedLinearRegression` de MLlib):

```
victorias ~ Binomial(partidas, p)
logit(p) = b0 + b_nivel · logit(nivel del jugador) + Σ b_k · lleva_carta_k
```

- **Nivel del jugador**: su winrate en *otros* torneos cEDH, con cualquier comandante. Se excluye el torneo que se predice (sin fuga de información) y se suaviza hacia la media (*empirical Bayes*, prior de 20 partidas) para que 3 partidas no den un 100 %.
- **Paquetes**: las cartas que aparecen exactamente en los mismos mazos se agrupan en una variable, porque el modelo no podría separarlas.
- Si la matriz es casi singular, se reajusta con una regularización L2 mínima (1e-4).
- **Validación**: `tests/test_card_model.py` genera datos con efectos conocidos y comprueba que el modelo los recupera, incluida una carta sin efecto que solo usan los buenos jugadores: en bruto parece buena y el modelo la deja en neutra.

### Limitaciones

- Es un estudio observacional: asociación, no causalidad.
- Las partidas de un mismo mazo no son independientes (mismo jugador, mismos rivales), así que los intervalos son algo optimistas.
- No se ajusta todavía por la dificultad de los rivales (los datos de rondas están disponibles en la API).

---

## Decisiones técnicas

- **Ingesta respetuosa con el rate limit**: la búsqueda masiva de TopDeck permite 5 peticiones/min. Se descarga en ventanas de 7 días con espera entre peticiones y reintentos con backoff ante `429` / `5xx`.
- **Idempotencia**: las ventanas ya descargadas se saltan y solo se refrescan las recientes. Escritura atómica (fichero temporal + rename).
- **JSON Lines en Bronze**: un registro por línea para que Spark reparta la lectura.
- **Esquemas explícitos**: `deckObj` se lee como texto. Si Spark infiriera su esquema, crearía una columna por cada nombre de carta.
- **Clave de cruce `oracle_id`**: los nombres se normalizan (tildes, caras `A // B`, sufijos de exportación) y las **reimpresiones con otro nombre** se unifican con `config/card_aliases.csv`.
- **Joins**: `broadcast` de las tablas pequeñas y un *non-equi join* por fecha para la comparación justa.
- **Tests**: unitarios para el parseo y la estadística; end-to-end Bronze → Gold con datos sintéticos; validación del modelo con efectos conocidos.

## Problemas encontrados y cómo se resolvieron

| Problema | Síntoma | Solución |
|---|---|---|
| `released_at` de `oracle_cards` es la fecha de una **reimpresión**, no de la primera edición | Inclusiones de hasta el 2.600 % | Fecha de disponibilidad = primera aparición de la carta en TopDeck |
| Cartas casi universales | Deltas de +20 % con un grupo "sin" de 1–2 mazos | Muestra mínima en **ambos** grupos, medida en mazos y jugadores |
| Comparaciones múltiples | 14 cartas "significativas" que encajaban con el azar | Benjamini-Hochberg (FDR) |
| Hojas de pegatinas de Unfinity en las listas | 8 "cartas" con estadísticas idénticas | Excluir secciones y tipos que no son mazo principal |
| `deckObj` incluye una sección `metadata` | Campos de metadatos contados como cartas | Lista de secciones que no son cartas |
| El texto de las listas trae `\n` literal | Cada lista se leía como una sola línea | Normalizar los saltos de línea antes de parsear |
| Scryfall cambió su bulk a `jsonl_download_uri` (`.jsonl.gz`) | `KeyError: 'download_uri'` | Soportar ambos formatos; Spark lee el `.gz` directamente |
| PySpark 3.5 usa `distutils` (eliminado en Python 3.12) | Fallos en `toPandas()` y al importar `pyspark.ml` | Exportar CSV con Spark y añadir `setuptools` |
| Python 3.14 del sistema no soportado por PySpark 3.5 | Workers de Spark que fallan | Entorno fijado a Python 3.12 con `uv` |
| `pathlib` convierte `s3a://bucket` en `s3a:/bucket` | Rutas S3 rotas | Clase `LakePath`: admite `/` pero conserva el esquema |
| MinIO retiró sus imágenes de Docker Hub (oct. 2025) | `pull access denied for minio/mc` | Imagen gratuita de Chainguard; el pipeline crea el bucket con reintentos, sin depender de `mc` |
| La imagen de Airflow 3.4 usa Debian 13, sin Java 17 en sus paquetes | `openjdk-17-jre-headless has no installation candidate` | Copiar Java 17 de la imagen oficial `eclipse-temurin:17-jre` (misma versión que el pipeline y la CI) |
| La imagen de Airflow instala con `pip --user`, incompatible con un entorno virtual | Fallo al instalar el pipeline en su venv | `PIP_USER=false` al instalar en el venv del pipeline |
| Silver + Gold + modelo en una sola sesión de Spark dentro de Docker | El proceso Java muere en el modelo (`Answer from Java side is empty`) | `all` lanza cada paso de Spark en su propio proceso y Gold libera la caché |

---

## Puesta en marcha

### Opción A — Local (WSL2 / Linux)

```bash
sudo apt install -y openjdk-17-jdk make          # Spark necesita Java
curl -LsSf https://astral.sh/uv/install.sh | sh  # gestor de entornos (instala Python 3.12)
cp .env.example .env                             # y pega tu TOPDECK_API_KEY
make setup && source .venv/bin/activate
make test
python -m cedh_pipeline.run all                  # ingest + silver + gold + model
```

### Opción B — Docker con MinIO

```bash
cp .env.example .env
make docker-build
make docker-test
make docker-run      # levanta MinIO y ejecuta el pipeline completo (el bucket se crea solo)
```

La consola de MinIO queda en http://localhost:9001 (usuario y contraseña: `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` del `.env`). Ahí se ven las carpetas `bronze/`, `silver/` y `gold/` del bucket `cedh-lake`.

### Opción C — Local contra MinIO

```bash
make minio-up        # solo MinIO (el bucket lo crea la ingesta)
# en .env: LAKE_ROOT=s3a://cedh-lake, S3_ENDPOINT=http://localhost:9000 y las claves AWS_*
python -m cedh_pipeline.run all
```

La primera ejecución descarga los jars de Delta Lake, que quedan en caché. La ingesta completa de un año tarda unos 10–12 minutos por el rate limit.

### Tu lista

Exporta tu mazo desde Moxfield (*Export → Text*) y guárdalo en `data/input/my_deck.txt`. Si alguna carta es una reimpresión con otro nombre, añádela a `config/card_aliases.csv`.

### Opción D — Orquestado con Airflow

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env    # para que Airflow pueda escribir en data/exports
make airflow-build
make airflow-up                        # MinIO + Airflow
```

Abre http://localhost:8080, activa el DAG `cedh_card_performance` y lánzalo con ▶. Sin login: es una configuración solo para uso local. Para pararlo: `make airflow-down`.

### Pasos sueltos

```bash
python -m cedh_pipeline.run ingest-topdeck
python -m cedh_pipeline.run ingest-scryfall
python -m cedh_pipeline.run silver
python -m cedh_pipeline.run gold
python -m cedh_pipeline.run model
```

Los resultados quedan en `data/gold/` (Delta) y en `data/exports/*.csv` para Power BI.

### Configuración (`.env`)

| Variable | Por defecto | Uso |
|---|---|---|
| `TARGET_COMMANDERS` | `Tymna the Weaver;Dargo, the Shipwrecker` | Pareja a analizar |
| `INGEST_START` / `INGEST_END` | `2026-01-01` / hoy | Rango de torneos |
| `CEDH_MIN_STAPLE_INDEX` | `6` | Corte del índice de competitividad |
| `MIN_DECKS` / `MIN_PLAYERS` / `MIN_GAMES` | `30` / `10` / `30` | Muestra mínima por carta |
| `FDR_ALPHA` | `0.05` | Tasa de falsos descubrimientos |
| `RECENT_DAYS` | `90` | Ventana del periodo reciente |
| `MODEL_REG_PARAM` | `0` | Regularización L2 del modelo |
| `LAKE_ROOT` | *(vacío = `data/`)* | Raíz del lago: carpeta local o `s3a://bucket` |
| `S3_ENDPOINT` | — | Endpoint de MinIO (sin definir en AWS S3) |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `minioadmin` / `minioadmin123` | Credenciales de MinIO en Docker |

## Estructura

```
├── config/card_aliases.csv        # reimpresiones con otro nombre
├── dags/cedh_pipeline_dag.py      # DAG diario de Airflow
├── src/cedh_pipeline/
│   ├── config.py                  # configuración desde .env
│   ├── spark.py                   # SparkSession + Delta (+ S3A si el lago está en S3)
│   ├── storage.py                 # acceso al lago desde Python: local o S3 / MinIO
│   ├── parsing.py                 # parseo de listas, normalización, alias
│   ├── ingest/topdeck.py          # Bronze: API TopDeck
│   ├── ingest/scryfall.py         # Bronze: bulk Scryfall
│   ├── silver/transform.py        # Bronze → Silver (+ clasificación cEDH)
│   ├── gold/card_performance.py   # delta bruto, FDR, tendencia
│   ├── gold/card_model.py         # modelo MLlib ajustado por jugador
│   └── run.py                     # CLI
├── tests/                         # unitarios, end-to-end y validación del modelo
├── data/input/my_deck.txt
└── Dockerfile · Dockerfile.airflow · docker-compose.yml · Makefile
```

## Roadmap

- [x] Bronze / Silver / Gold con PySpark + Delta Lake, Docker y tests
- [x] Clasificación de torneos cEDH / casual
- [x] Corrección por comparaciones múltiples y tendencia reciente
- [x] Modelo MLlib ajustado por el nivel del jugador
- [ ] Dashboard en Power BI
- [x] MinIO (almacenamiento compatible con S3) en el docker-compose
- [x] Orquestación diaria con Airflow
- [x] CI con GitHub Actions
- [ ] Datos de rondas: ajustar también por el nivel de los rivales
- [ ] Análisis de co-ocurrencia para detectar paquetes de cartas

---

Data provided by [TopDeck.gg](https://topdeck.gg) · Card data from [Scryfall](https://scryfall.com).
Proyecto no oficial, sin relación con Wizards of the Coast.

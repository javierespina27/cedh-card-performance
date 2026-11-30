# 🦞 cEDH Card Performance — TopDeck.gg × Scryfall

Pipeline de datos con **PySpark + Delta Lake** que responde a una pregunta concreta:

> En los mazos de **Tymna the Weaver + Dargo, the Shipwrecker**, ¿qué cartas están asociadas a ganar más, y cuáles de mi lista rinden peor que las alternativas?

Cruza los resultados reales de torneos de **TopDeck.gg** con los datos de cartas de **Scryfall**, siguiendo una arquitectura **medallion** (Bronze → Silver → Gold).

---

## Arquitectura

```
 TopDeck.gg API ──┐                                                     ┌─► exports/*.csv ─► Power BI
 (torneos, listas)│    ┌─────────┐     ┌──────────────┐     ┌─────────┐ │
                  ├──► │ BRONZE  │ ──► │    SILVER    │ ──► │  GOLD   │─┤
 Scryfall bulk ───┤    │ JSONL   │     │ Delta tables │     │ Delta   │ │
 (oracle_cards)   │    │ crudo   │     │ normalizadas │     │ métricas│ └─► notebooks
 Mi lista ────────┘    └─────────┘     └──────────────┘     └─────────┘
 (Moxfield .txt)
```

| Capa | Contenido | Tablas |
|---|---|---|
| **Bronze** | Respuestas de las APIs sin tocar, en JSON Lines, particionadas por mes / fecha de ingesta | `topdeck/tournaments`, `scryfall/oracle_cards` |
| **Silver** | Datos limpios y normalizados | `tournaments`, `standings`, `deck_cards`, `cards`, `my_deck` |
| **Gold** | Métricas listas para analizar | `card_performance`, `pair_summary` |

## La métrica

Para cada carta **X** en los mazos de la pareja:

- `winrate_con`: victorias / partidas de los mazos que llevan X
- `winrate_sin`: lo mismo para los que **no** la llevan, **solo en torneos posteriores a la salida de X** (si no, una carta nueva se compararía con mazos que no podían llevarla)
- `delta = winrate_con − winrate_sin`
- `winrate_con_ic_*`: intervalo de confianza de **Wilson** al 95 %
- `delta_ic_*` y `significativo`: si el intervalo del delta no cruza el 0
- `inclusion`: % de mazos de la pareja que llevan la carta
- `en_mi_mazo`: si la carta está en mi lista

> ⚠️ **Limitaciones**: es una correlación, no una causa. El nivel del jugador influye (por eso se muestra `jugadores_con`), las partidas de un mismo mazo no son independientes y en una mesa de 4 el winrate "neutro" ronda el 25 %, no el 50 %.

## Modelo ajustado por el nivel del jugador

El delta "bruto" mezcla dos cosas: el efecto de la carta y el nivel de quien la juega.
Una carta que solo usan los mejores jugadores parecerá buena aunque no aporte nada.

`gold/card_model` ajusta una **regresión logística binomial** (`GeneralizedLinearRegression` de MLlib):

```
victorias ~ Binomial(partidas, p)
logit(p) = b0 + b_nivel · logit(nivel del jugador) + Σ b_k · lleva_carta_k
```

- **Nivel del jugador**: su winrate en *otros* torneos cEDH (con cualquier comandante), excluyendo el
  torneo que se predice para evitar fuga de información, y suavizado hacia la media (empirical Bayes).
- **Paquetes**: las cartas que aparecen exactamente en los mismos mazos se agrupan en una sola variable.
- **Salida**: `efecto_ajustado` en puntos de winrate con intervalo de confianza, p-valor y q-valor
  (Benjamini-Hochberg), junto al `delta_bruto` para comparar.
- **Validación**: `tests/test_card_model.py` genera datos con efectos conocidos y comprueba que el modelo
  los recupera, incluido el caso de una carta sin efecto que solo juegan los buenos jugadores.

## Decisiones técnicas

- **Ingesta respetuosa con el rate limit**: la búsqueda masiva de TopDeck permite 5 peticiones/min, así que se descarga por ventanas de 7 días, con espera entre peticiones y reintentos con backoff ante `429`/`5xx`.
- **Idempotencia**: las ventanas ya descargadas se saltan; solo se refrescan las recientes (pueden llegar torneos nuevos). Escritura atómica con fichero temporal.
- **JSON Lines en Bronze**: un registro por línea para que Spark pueda repartir la lectura (el bulk de Scryfall llega como un único array y se convierte).
- **Esquemas explícitos**: `deckObj` se lee como texto. Si Spark infiriera su esquema, crearía una columna por cada nombre de carta.
- **Clave de cruce `oracle_id`**: los nombres se normalizan (tildes, cartas de doble cara `A // B`, sufijos de exportación) antes de cruzar con Scryfall.
- **Joins**: `broadcast` de la tabla pequeña de mazos y un *non-equi join* por fecha para la comparación justa.

## Puesta en marcha

### Opción A — Local (WSL2 + VS Code)

```bash
sudo apt install -y openjdk-17-jdk python3-venv   # Spark necesita Java
cp .env.example .env                               # y pega tu TOPDECK_API_KEY
make setup && source .venv/bin/activate
make test
make all        # ingest + silver + gold
```

### Opción B — Docker

```bash
cp .env.example .env
make docker-build
make docker-test
make docker-run
```

La primera ejecución descarga los jars de Delta Lake (se quedan en caché). La ingesta completa de 2026 tarda unos minutos por el rate limit.

### Tu lista

Exporta tu mazo desde Moxfield (*Export → Text*) y guárdalo en `data/input/my_deck.txt`.

### Pasos sueltos

```bash
python -m cedh_pipeline.run ingest-topdeck
python -m cedh_pipeline.run ingest-scryfall
python -m cedh_pipeline.run silver
python -m cedh_pipeline.run gold
python -m cedh_pipeline.run model
```

Los resultados quedan en `data/gold/` (Delta) y en `data/exports/*.csv` para Power BI.

## Estructura

```
├── src/cedh_pipeline/
│   ├── config.py              # configuración desde .env
│   ├── spark.py               # SparkSession + Delta
│   ├── parsing.py             # parseo de listas y normalización (funciones puras)
│   ├── ingest/topdeck.py      # Bronze: API TopDeck
│   ├── ingest/scryfall.py     # Bronze: bulk Scryfall
│   ├── silver/transform.py    # Bronze → Silver
│   ├── gold/card_performance.py
│   └── run.py                 # CLI
├── tests/                     # unitarios + end-to-end con datos sintéticos
├── data/input/my_deck.txt
├── Dockerfile · docker-compose.yml · Makefile
```

## Roadmap

- [x] Fase 1: Bronze/Silver/Gold con PySpark + Delta, Docker y tests
- [ ] Fase 2: MinIO (almacenamiento compatible con S3) en el docker-compose
- [ ] Fase 3: orquestación diaria con Airflow
- [ ] Fase 4: CI con GitHub Actions
- [ ] Dashboard en Power BI
- [ ] Análisis por periodos (entre baneos / sets) y ponderación por antigüedad
- [x] Regresión logística con MLlib ajustada por el nivel del jugador
- [x] Corrección por comparaciones múltiples (Benjamini-Hochberg) y tendencia reciente
- [ ] Datos de rondas: ajustar también por el nivel de los rivales

---

Data provided by [TopDeck.gg](https://topdeck.gg) · Card data from [Scryfall](https://scryfall.com).
Proyecto no oficial, sin relación con Wizards of the Coast.

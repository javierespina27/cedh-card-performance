"""Modelo de cartas ajustado por el nivel del jugador (MLlib, GLM binomial).

Para cada mazo de la pareja objetivo en torneos cEDH:

    victorias ~ Binomial(partidas, p)
    logit(p) = b0 + b_nivel * logit(nivel_jugador) [+ b_hist * sin_historial]
                  + sum_k  b_k * lleva_carta_k

- nivel_jugador: winrate del jugador en OTROS torneos cEDH (con cualquier comandante),
  suavizado hacia la media global (empirical Bayes) para que pocas partidas no den
  valores extremos. Se excluye el propio torneo para que el resultado no se use para
  predecirse a sí mismo (fuga de información).
- Cartas candidatas: las comparables de card_performance (mínimo de mazos con/sin y
  de jugadores). Las cartas que aparecen exactamente en los mismos mazos se agrupan
  en un "paquete": el modelo no puede separar su efecto (matriz singular).
- Resultado: efecto de cada carta en puntos de winrate, ajustado por el nivel del
  jugador, con intervalo de confianza, p-valor y q-valor (Benjamini-Hochberg).

Limitación: los errores estándar asumen partidas independientes (mismo jugador y
mismo torneo comparten mesa y rivales), así que son algo optimistas.
"""
from __future__ import annotations

import logging
import math

from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.ml.regression import GeneralizedLinearRegression
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cedh_pipeline.config import Settings, settings as default_settings
from cedh_pipeline.gold.card_performance import (
    NON_DECK_TYPES, Z, _read, benjamini_hochberg, export_csv, target_decks)
from cedh_pipeline.spark import table_format

log = logging.getLogger(__name__)

PRIOR_GAMES = 20  # fuerza del suavizado: equivale a 20 partidas con el winrate medio

RESULT_SCHEMA = (
    "feature string, n_cartas int, card_keys array<string>, en_mi_mazo boolean, "
    "decks_con long, inclusion double, delta_bruto double, "
    "coef double, odds_ratio double, efecto_ajustado double, "
    "efecto_ic_bajo double, efecto_ic_alto double, p_valor double, q_valor double, "
    "significativo boolean"
)


def _logit(p: float) -> float:
    return math.log(p / (1 - p))


# --------------------------------------------------------------------------- nivel
def player_skill(spark: SparkSession, cfg: Settings) -> tuple[DataFrame, float]:
    """Nivel de cada jugador en cada torneo, calculado con el resto de sus torneos cEDH."""
    cedh = (_read(spark, cfg.silver / "tournament_competitiveness")
            .filter(F.col("is_cedh")).select("tid"))
    st = (_read(spark, cfg.silver / "standings").filter(F.col("games") > 0)
          .join(F.broadcast(cedh), "tid").select("tid", "player_id", "wins", "games"))

    tot = st.agg(F.sum("wins").alias("w"), F.sum("games").alias("g")).first()
    p0 = (tot.w / tot.g) if tot and tot.g else 0.25

    per_t = st.groupBy("player_id", "tid").agg(F.sum("wins").alias("w_t"), F.sum("games").alias("g_t"))
    per_p = st.groupBy("player_id").agg(F.sum("wins").alias("w_p"), F.sum("games").alias("g_p"))
    k = PRIOR_GAMES
    skill = (per_t.join(per_p, "player_id")
             .withColumn("g_otros", F.col("g_p") - F.col("g_t"))
             .withColumn("w_otros", F.col("w_p") - F.col("w_t"))
             .withColumn("nivel", (F.col("w_otros") + k * p0) / (F.col("g_otros") + k))
             .withColumn("nivel_logit", F.log(F.col("nivel") / (1 - F.col("nivel"))))
             .withColumn("sin_historial", (F.col("g_otros") == 0).cast("double"))
             .select("player_id", "tid", "nivel", "nivel_logit", "sin_historial", "g_otros"))
    return skill, p0


# --------------------------------------------------------------------------- cartas
def deck_card_keys(spark: SparkSession, cfg: Settings, decks: DataFrame) -> DataFrame:
    """(deck_id, card_key) de los mazos dados, con la misma limpieza que card_performance."""
    cards = _read(spark, cfg.silver / "cards").select("card_name_norm", "oracle_id", "type_line")
    return (_read(spark, cfg.silver / "deck_cards").filter(~F.col("is_commander"))
            .join(F.broadcast(decks.select("deck_id")), "deck_id")
            .join(cards, "card_name_norm", "left")
            .filter(~F.coalesce(F.col("type_line"), F.lit("")).rlike(NON_DECK_TYPES))
            .select("deck_id", F.coalesce("oracle_id", "card_name_norm").alias("card_key"))
            .distinct())


def build_features(dck: DataFrame, eligible: DataFrame) -> list[tuple[str, list[str]]]:
    """Agrupa en paquetes las cartas que aparecen exactamente en los mismos mazos.

    dck: (deck_id, card_key) · eligible: (card_key, card)
    Devuelve [(nombre_feature, [card_keys])] en orden determinista.
    """
    firmas = (dck.join(eligible.select("card_key"), "card_key")
              .groupBy("card_key")
              .agg(F.sha2(F.concat_ws(",", F.sort_array(F.collect_list("deck_id"))), 256).alias("firma")))
    paquetes = (firmas.join(eligible.select("card_key", "card"), "card_key")
                .groupBy("firma")
                .agg(F.sort_array(F.collect_list(F.coalesce("card", "card_key"))).alias("cartas"),
                     F.sort_array(F.collect_list("card_key")).alias("card_keys"))
                .collect())
    paquetes = sorted(paquetes, key=lambda r: r.cartas[0])
    return [(" + ".join(r.cartas), list(r.card_keys)) for r in paquetes]


# --------------------------------------------------------------------------- modelo
def fit_card_model(spark: SparkSession, per_deck: DataFrame, features: list[tuple[str, list[str]]],
                   p0: float, cfg: Settings) -> tuple[list[dict], dict]:
    """Ajusta el GLM binomial.

    per_deck: deck_id, wins, games, nivel_logit, sin_historial, keys (array<string>)
    """
    # sin_historial solo entra si varía (si es constante, es colineal con el intercepto)
    hist_stats = per_deck.agg(F.min("sin_historial").alias("mn"), F.max("sin_historial").alias("mx")).first()
    use_hist = hist_stats.mn != hist_stats.mx
    base = ["nivel_jugador (logit)"] + (["sin_historial"] if use_hist else [])
    nb = len(base)
    n = nb + len(features)

    key_to_idx = {k: nb + i for i, (_, keys) in enumerate(features) for k in keys}
    bkeys = spark.sparkContext.broadcast(key_to_idx)

    @F.udf(VectorUDT())
    def to_vector(keys, nivel_logit, sin_historial):
        idx = sorted({bkeys.value[k] for k in (keys or []) if k in bkeys.value})
        head = [float(nivel_logit)] + ([float(sin_historial)] if use_hist else [])
        return Vectors.sparse(n, list(range(nb)) + idx, head + [1.0] * len(idx))

    vec = per_deck.withColumn("features", to_vector("keys", "nivel_logit", "sin_historial"))
    # Binomial con pesos: una fila de victorias y otra de no-victorias por mazo
    data = (vec.select("features", F.lit(1.0).alias("label"), F.col("wins").cast("double").alias("w"))
            .unionByName(vec.select("features", F.lit(0.0).alias("label"),
                                    (F.col("games") - F.col("wins")).cast("double").alias("w")))
            .filter(F.col("w") > 0)
            .cache())

    def _fit(reg: float):
        glr = GeneralizedLinearRegression(family="binomial", link="logit", weightCol="w",
                                          maxIter=100, regParam=reg)
        m = glr.fit(data)
        s = m.summary
        # el último elemento de cada lista es el intercepto
        return (m, [float(x) for x in s.coefficientStandardErrors],
                [float(x) for x in s.pValues], float(s.aic))

    reg_used = cfg.model_reg_param
    try:
        model, se_all, p_all, aic = _fit(reg_used)
    except Exception:  # noqa: BLE001 - matriz singular: Spark no da errores estándar
        # Cartas casi siempre juntas hacen la matriz (casi) singular. Una regularización
        # L2 mínima la vuelve invertible a cambio de un sesgo despreciable.
        reg_used = max(cfg.model_reg_param, 1e-4)
        log.warning("Matriz singular: se reajusta con regularización L2 = %g", reg_used)
        try:
            model, se_all, p_all, aic = _fit(reg_used)
        except Exception as exc:  # noqa: BLE001
            log.warning("El modelo no ha podido calcular errores estándar (%s)", exc)
            model = GeneralizedLinearRegression(family="binomial", link="logit", weightCol="w",
                                                maxIter=100, regParam=reg_used).fit(data)
            se_all = p_all = [math.nan] * (n + 1)
            aic = math.nan
    coefs = [float(x) for x in model.coefficients]
    data.unpersist()

    scale = p0 * (1 - p0)  # derivada de la logística en la media: coef -> puntos de winrate
    card_p = [p_all[nb + j] for j in range(len(features))]
    valid = [p for p in card_p if not math.isnan(p)]
    q_valid = iter(benjamini_hochberg(valid))
    card_q = [math.nan if math.isnan(p) else next(q_valid) for p in card_p]

    results = []
    for j, (name, keys) in enumerate(features):
        c, se, p, q = coefs[nb + j], se_all[nb + j], card_p[j], card_q[j]
        results.append({
            "feature": name, "n_cartas": len(keys), "card_keys": keys,
            "coef": c, "odds_ratio": math.exp(c),
            "efecto_ajustado": c * scale,
            "efecto_ic_bajo": (c - Z * se) * scale, "efecto_ic_alto": (c + Z * se) * scale,
            "p_valor": p, "q_valor": q,
            "significativo": (not math.isnan(q)) and q < cfg.fdr_alpha,
        })

    info = {
        "mazos": per_deck.count(), "features_cartas": len(features), "winrate_medio": p0,
        "coef_nivel": coefs[0], "se_nivel": se_all[0], "p_nivel": p_all[0],
        "aic": aic, "regularizacion_l2": float(reg_used),
        "significativas_fdr": sum(r["significativo"] for r in results),
    }
    return results, info


# --------------------------------------------------------------------------- orquestación
def build(spark: SparkSession, cfg: Settings) -> tuple[DataFrame, DataFrame] | None:
    perf_path = cfg.gold / "card_performance"
    eligible = (_read(spark, perf_path).filter(F.col("muestra_suficiente"))
                .select("card_key", "card", "en_mi_mazo", "decks_con", "inclusion",
                        F.col("delta").alias("delta_bruto")))
    if eligible.limit(1).count() == 0:
        log.warning("Modelo: no hay cartas comparables en card_performance; se omite")
        return None

    decks = target_decks(spark, cfg).cache()
    skill, p0 = player_skill(spark, cfg)
    dck = deck_card_keys(spark, cfg, decks).cache()
    features = build_features(dck, eligible)
    log.info("Modelo: %d cartas comparables -> %d features (paquetes agrupados)",
             eligible.count(), len(features))

    per_deck = (decks.join(skill, ["player_id", "tid"], "left")
                .fillna({"nivel_logit": _logit(p0), "sin_historial": 1.0})
                .join(dck.groupBy("deck_id").agg(F.collect_set("card_key").alias("keys")), "deck_id", "left")
                .select("deck_id", "wins", "games", "nivel_logit", "sin_historial", "keys")
                .cache())

    results, info = fit_card_model(spark, per_deck, features, p0, cfg)
    log.info("Modelo: coef. nivel del jugador = %.2f (p=%.2g) | %d cartas significativas tras FDR",
             info["coef_nivel"], info["p_nivel"], info["significativas_fdr"])

    # Contexto de cada feature (para paquetes: todas sus cartas están en los mismos mazos)
    ctx = {r.card_key: r for r in eligible.collect()}
    for r in results:
        first = ctx[r["card_keys"][0]]
        r["en_mi_mazo"] = any(bool(ctx[k].en_mi_mazo) for k in r["card_keys"])
        r["decks_con"] = first.decks_con
        r["inclusion"] = first.inclusion
        r["delta_bruto"] = first.delta_bruto

    cols = [c.split()[0] for c in RESULT_SCHEMA.split(", ")]
    model_df = (spark.createDataFrame([tuple(r[c] for c in cols) for r in results], RESULT_SCHEMA)
                .orderBy(F.col("efecto_ajustado").desc()))
    info_df = spark.createDataFrame([info])

    decks.unpersist()
    dck.unpersist()
    per_deck.unpersist()
    return model_df, info_df


def run(spark: SparkSession, cfg: Settings = default_settings) -> None:
    out = build(spark, cfg)
    if out is None:
        return
    fmt = table_format()
    cfg.exports.mkdir(parents=True, exist_ok=True)
    for name, df in [("card_model", out[0]), ("card_model_info", out[1])]:
        df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(str(cfg.gold / name))
        export_csv(df.drop("card_keys") if "card_keys" in df.columns else df, cfg.exports / f"{name}.csv")
        log.info("Gold: %s escrita (+ exports/%s.csv)", name, name)

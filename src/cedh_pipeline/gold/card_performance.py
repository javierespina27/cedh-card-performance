"""Silver -> Gold: rendimiento de cada carta en los mazos de la pareja objetivo.

Para cada carta X, comparamos:
  winrate_con = victorias / partidas de los mazos de la pareja que llevan X
  winrate_sin = lo mismo para los que NO la llevan, pero solo con mazos de
                torneos posteriores a la salida de X (comparación justa)
  delta       = winrate_con - winrate_sin

Incluye intervalos de confianza:
  * Wilson (95 %) para winrate_con
  * aproximación normal (95 %) para el delta -> `significativo` si no cruza 0

Nota: las partidas de un mismo mazo no son independientes entre sí (mismo
jugador, mismo torneo), así que los intervalos son algo optimistas.
"""
from __future__ import annotations

import logging
import math

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cedh_pipeline import parsing
from cedh_pipeline.config import Settings, settings as default_settings
from cedh_pipeline.spark import table_format

log = logging.getLogger(__name__)

Z = 1.96
EPOCH_MTG = "1993-08-05"


def wilson_interval(wins: float, n: float, z: float = Z) -> tuple[float, float]:
    """Versión Python (para tests y referencia) del intervalo de Wilson."""
    if n <= 0:
        return (math.nan, math.nan)
    p = wins / n
    denom = 1 + z**2 / n
    center = (p + z**2 / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z**2 / (4 * n**2)) / denom
    return (center - half, center + half)


def _wilson_cols(wins: str, n: str, prefix: str) -> list:
    p = F.col(wins) / F.col(n)
    nn = F.col(n)
    denom = 1 + F.lit(Z**2) / nn
    center = (p + F.lit(Z**2) / (2 * nn)) / denom
    half = F.lit(Z) * F.sqrt(p * (1 - p) / nn + F.lit(Z**2) / (4 * nn * nn)) / denom
    return [(center - half).alias(f"{prefix}_ic_bajo"), (center + half).alias(f"{prefix}_ic_alto")]


def _read(spark: SparkSession, path) -> DataFrame:
    return spark.read.format(table_format()).load(str(path))


def target_decks(spark: SparkSession, cfg: Settings) -> DataFrame:
    key = parsing.commander_key(cfg.target_commanders)
    decks = (_read(spark, cfg.silver / "standings")
             .filter((F.col("commander_key") == key) & F.col("has_decklist") & (F.col("games") > 0)))
    if cfg.only_cedh:
        cedh = (_read(spark, cfg.silver / "tournament_competitiveness")
                .filter(F.col("is_cedh")).select("tid"))
        decks = decks.join(F.broadcast(cedh), "tid")
    if cfg.gold_from:
        decks = decks.filter(F.col("start_date") >= F.lit(cfg.gold_from))
    if cfg.gold_to:
        decks = decks.filter(F.col("start_date") <= F.lit(cfg.gold_to))
    return decks.select("deck_id", "tid", "start_date", "standing", "player_id", "wins", "draws", "losses", "games")


def build_card_performance(spark: SparkSession, cfg: Settings) -> DataFrame:
    decks = target_decks(spark, cfg).cache()
    n_decks = decks.count()
    log.info("Gold: %d mazos de %s", n_decks, " + ".join(cfg.target_commanders))
    if n_decks == 0:
        log.warning("No hay mazos de la pareja objetivo. ¿Nombres de comandantes correctos?")

    cards = _read(spark, cfg.silver / "cards").select(
        "oracle_id", F.col("name").alias("card"), "card_name_norm", "released_at",
        "type_line", "mana_value", "price_eur")

    # Cartas de cada mazo (sin comandantes), con su ficha de Scryfall
    deck_cards = (
        _read(spark, cfg.silver / "deck_cards").filter(~F.col("is_commander"))
        .join(F.broadcast(decks.select("deck_id")), "deck_id")
        .join(cards, "card_name_norm", "left")
        .withColumn("card_key", F.coalesce("oracle_id", "card_name_norm"))
        .withColumn("card", F.coalesce("card", "card_name"))
        .select("deck_id", "card_key", "card", "released_at", "type_line", "mana_value", "price_eur")
        .dropDuplicates(["deck_id", "card_key"])
    )

    # Primera aparición de cada carta en CUALQUIER lista de TopDeck (todos los torneos):
    # a partir de esa fecha la carta estaba disponible para jugarse.
    first_seen = (
        _read(spark, cfg.silver / "deck_cards")
        .join(cards.select("card_name_norm", "oracle_id"), "card_name_norm", "left")
        .withColumn("card_key", F.coalesce("oracle_id", "card_name_norm"))
        .groupBy("card_key").agg(F.min("start_date").alias("first_seen"))
    )

    con = (deck_cards.join(decks, "deck_id")
           .groupBy("card_key")
           .agg(F.first("card").alias("card"),
                F.first("released_at").alias("released_at"),
                F.first("type_line").alias("type_line"),
                F.first("mana_value").alias("mana_value"),
                F.first("price_eur").alias("price_eur"),
                F.countDistinct("deck_id").alias("decks_con"),
                F.countDistinct("player_id").alias("jugadores_con"),
                F.sum("wins").alias("w_con"),
                F.sum("draws").alias("d_con"),
                F.sum("games").alias("g_con")))

    # Totales de la pareja SOLO en torneos posteriores a la salida de cada carta
    con = con.join(first_seen, "card_key", "left")
    released = con.select("card_key", F.coalesce("first_seen", F.to_date(F.lit(EPOCH_MTG))).alias("rel"))
    totals = (released.join(F.broadcast(decks), F.col("start_date") >= F.col("rel"))
              .groupBy("card_key")
              .agg(F.count("deck_id").alias("decks_tot"),
                   F.sum("wins").alias("w_tot"),
                   F.sum("games").alias("g_tot")))

    perf = (
        con.join(totals, "card_key")
        .withColumn("w_sin", F.col("w_tot") - F.col("w_con"))
        .withColumn("g_sin", F.col("g_tot") - F.col("g_con"))
        .withColumn("decks_sin", F.col("decks_tot") - F.col("decks_con"))
        .withColumn("inclusion", F.col("decks_con") / F.col("decks_tot"))
        .withColumn("winrate_con", F.col("w_con") / F.col("g_con"))
        .withColumn("winrate_sin", F.when(F.col("g_sin") > 0, F.col("w_sin") / F.col("g_sin")))
        .withColumn("delta", F.col("winrate_con") - F.col("winrate_sin"))
        .select("*", *_wilson_cols("w_con", "g_con", "winrate_con"))
    )

    se = F.sqrt(F.col("winrate_con") * (1 - F.col("winrate_con")) / F.col("g_con")
                + F.col("winrate_sin") * (1 - F.col("winrate_sin")) / F.col("g_sin"))
    perf = (perf
            .withColumn("delta_ic_bajo", F.col("delta") - Z * se)
            .withColumn("delta_ic_alto", F.col("delta") + Z * se)
            .withColumn("muestra_suficiente",
                        (F.col("g_con") >= cfg.min_games) & (F.col("g_sin") >= cfg.min_games)
                        & (F.col("jugadores_con") >= cfg.min_players))
            .withColumn("significativo", F.col("muestra_suficiente") & (
                (F.col("delta_ic_bajo") > 0) | (F.col("delta_ic_alto") < 0))))

    # Marcar las cartas de mi lista (y añadir las que no tengan datos)
    my_deck_path = cfg.silver / "my_deck"
    try:
        mine = (_read(spark, my_deck_path)
                .join(cards.select("card_name_norm", "oracle_id", F.col("card").alias("card_mine")),
                      "card_name_norm", "left")
                .select(F.coalesce("oracle_id", "card_name_norm").alias("card_key"),
                        F.coalesce("card_mine", "card_name").alias("card_mine"))
                .dropDuplicates(["card_key"])
                .withColumn("en_mi_mazo", F.lit(True)))
        commander_keys = [parsing.normalize_card_name(c) for c in cfg.target_commanders]
        commander_ids = [r.oracle_id for r in cards.filter(F.col("card_name_norm").isin(commander_keys))
                         .select("oracle_id").collect()]
        mine = mine.filter(~F.col("card_key").isin(commander_ids + commander_keys))
        perf = (perf.join(mine, "card_key", "full_outer")
                .withColumn("card", F.coalesce("card", "card_mine")).drop("card_mine")
                .fillna({"en_mi_mazo": False, "decks_con": 0, "g_con": 0,
                         "muestra_suficiente": False, "significativo": False}))
    except Exception:  # noqa: BLE001 - la tabla puede no existir
        log.warning("No hay silver/my_deck; la columna en_mi_mazo será siempre False")
        perf = perf.withColumn("en_mi_mazo", F.lit(False))

    decks.unpersist()
    return perf.select(
        "card", "card_key", "en_mi_mazo", "type_line", "mana_value", "price_eur", "first_seen",
        "decks_con", "decks_sin", "inclusion", "jugadores_con",
        "g_con", "w_con", "d_con", "winrate_con", "winrate_con_ic_bajo", "winrate_con_ic_alto",
        "g_sin", "winrate_sin", "delta", "delta_ic_bajo", "delta_ic_alto",
        "muestra_suficiente", "significativo",
    ).orderBy(F.col("muestra_suficiente").desc(), F.col("delta").desc_nulls_last())


def build_pair_summary(spark: SparkSession, cfg: Settings) -> DataFrame:
    """Resumen de la pareja por mes: mazos, winrate y conversión a top cut."""
    decks = target_decks(spark, cfg)
    tournaments = _read(spark, cfg.silver / "tournaments").select("tid", "top_cut", "players")
    return (decks.join(tournaments, "tid")
            .withColumn("mes", F.date_format("start_date", "yyyy-MM"))
            .withColumn("top_cut_hit", (F.col("top_cut") > 0) & (F.col("standing") <= F.col("top_cut")))
            .groupBy("mes")
            .agg(F.countDistinct("deck_id").alias("mazos"),
                 F.countDistinct("player_id").alias("jugadores"),
                 F.sum("games").alias("partidas"),
                 (F.sum("wins") / F.sum("games")).alias("winrate"),
                 F.avg(F.col("top_cut_hit").cast("double")).alias("conversion_top_cut"))
            .orderBy("mes"))


def export_csv(df: DataFrame, dest) -> None:
    """Escribe un único CSV con Spark (sin pasar por pandas)."""
    import shutil
    from pathlib import Path
    dest = Path(dest)
    tmp = dest.with_suffix(".tmp_csv")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(tmp))
    part = next(tmp.glob("part-*.csv"))
    shutil.move(str(part), str(dest))
    shutil.rmtree(tmp)


def run(spark: SparkSession, cfg: Settings = default_settings) -> None:
    fmt = table_format()
    cfg.exports.mkdir(parents=True, exist_ok=True)
    for name, df in [("card_performance", build_card_performance(spark, cfg)),
                     ("pair_summary", build_pair_summary(spark, cfg))]:
        df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(str(cfg.gold / name))
        # CSV pequeño para Power BI / Excel
        export_csv(df, cfg.exports / f"{name}.csv")
        log.info("Gold: %s escrita (+ exports/%s.csv)", name, name)

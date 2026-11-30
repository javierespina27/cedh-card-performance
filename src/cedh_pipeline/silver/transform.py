"""Bronze -> Silver.

Tablas que genera:
  silver/tournaments   1 fila por torneo
  silver/standings     1 fila por jugador y torneo (con su pareja de comandantes)
  silver/deck_cards    1 fila por carta y mazo
  silver/cards         1 fila por carta de Scryfall (clave: oracle_id)
  silver/my_deck       las cartas de tu lista de Moxfield
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from cedh_pipeline import parsing
from cedh_pipeline.config import Settings, settings as default_settings
from cedh_pipeline.ingest.scryfall import latest_bulk_path
from cedh_pipeline.spark import table_format

log = logging.getLogger(__name__)

# deckObj se declara como String: así Spark guarda el JSON crudo en vez de
# inferir una columna por cada nombre de carta (miles de columnas).
STANDING_SCHEMA = T.StructType([
    T.StructField("name", T.StringType()),
    T.StructField("id", T.StringType()),
    T.StructField("decklist", T.StringType()),
    T.StructField("deckObj", T.StringType()),
    T.StructField("leader", T.StringType()),
    T.StructField("wins", T.LongType()),
    T.StructField("draws", T.LongType()),
    T.StructField("losses", T.LongType()),
    T.StructField("winRate", T.DoubleType()),
])

TOURNAMENT_SCHEMA = T.StructType([
    T.StructField("TID", T.StringType()),
    T.StructField("tournamentName", T.StringType()),
    T.StructField("startDate", T.LongType()),
    T.StructField("game", T.StringType()),
    T.StructField("format", T.StringType()),
    T.StructField("swissNum", T.LongType()),
    T.StructField("topCut", T.LongType()),
    T.StructField("eventData", T.StructType([
        T.StructField("city", T.StringType()),
        T.StructField("state", T.StringType()),
        T.StructField("country", T.StringType()),
    ])),
    T.StructField("standings", T.ArrayType(STANDING_SCHEMA)),
    T.StructField("_ingested_at", T.StringType()),
])

CARD_STRUCT = T.StructType([
    T.StructField("card_name", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("section", T.StringType()),
])
DECK_STRUCT = T.StructType([
    T.StructField("cards", T.ArrayType(CARD_STRUCT)),
    T.StructField("commanders", T.ArrayType(T.StringType())),
])


@F.udf(DECK_STRUCT)
def parse_deck_udf(deck_obj, decklist, leader):
    cards = parsing.parse_deck(deck_obj, decklist)
    return {
        "cards": [{"card_name": n, "quantity": q, "section": s} for n, q, s in cards],
        "commanders": parsing.extract_commanders(cards, leader),
    }


normalize_udf = F.udf(parsing.normalize_card_name, T.StringType())
commander_key_udf = F.udf(parsing.commander_key, T.StringType())

# Solo los campos de Scryfall que usamos (el bulk trae muchísimos más)
SCRYFALL_SCHEMA = T.StructType([
    T.StructField("oracle_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("layout", T.StringType()),
    T.StructField("released_at", T.StringType()),
    T.StructField("type_line", T.StringType()),
    T.StructField("cmc", T.DoubleType()),
    T.StructField("color_identity", T.ArrayType(T.StringType())),
    T.StructField("legalities", T.StructType([T.StructField("commander", T.StringType())])),
    T.StructField("prices", T.StructType([T.StructField("eur", T.StringType()),
                                          T.StructField("usd", T.StringType())])),
    T.StructField("scryfall_uri", T.StringType()),
])

NON_CARD_LAYOUTS = ["token", "double_faced_token", "emblem", "art_series",
                    "vanguard", "planar", "scheme", "augment", "host"]


def _write(df: DataFrame, path) -> None:
    (df.write.format(table_format()).mode("overwrite")
       .option("overwriteSchema", "true").save(str(path)))
    log.info("  escrita %s", path)


# --------------------------------------------------------------------------- TopDeck
def build_topdeck(spark: SparkSession, cfg: Settings) -> None:
    src = str(cfg.bronze / "topdeck" / "tournaments" / "*" / "*.json")
    raw = spark.read.schema(TOURNAMENT_SCHEMA).json(src)

    # Si un torneo aparece en varias descargas, nos quedamos con la más reciente
    latest = Window.partitionBy("TID").orderBy(F.col("_ingested_at").desc())
    raw = (raw.filter(F.col("TID").isNotNull())
              .withColumn("_rn", F.row_number().over(latest))
              .filter("_rn = 1").drop("_rn"))

    tournaments = raw.select(
        F.col("TID").alias("tid"),
        F.col("tournamentName").alias("tournament_name"),
        F.to_date(F.from_unixtime("startDate")).alias("start_date"),
        "game", "format",
        F.col("swissNum").alias("swiss_rounds"),
        F.col("topCut").alias("top_cut"),
        F.size("standings").alias("players"),
        F.col("eventData.city").alias("city"),
        F.col("eventData.country").alias("country"),
    )
    _write(tournaments, cfg.silver / "tournaments")

    standings = (
        raw.select("TID", F.to_date(F.from_unixtime("startDate")).alias("start_date"),
                   F.posexplode("standings").alias("pos", "s"))
        .withColumn("deck", parse_deck_udf("s.deckObj", "s.decklist", "s.leader"))
        .select(
            F.col("TID").alias("tid"),
            "start_date",
            (F.col("pos") + 1).alias("standing"),
            F.concat_ws("#", "TID", (F.col("pos") + 1).cast("string")).alias("deck_id"),
            F.coalesce("s.id", "s.name").alias("player_id"),
            F.col("s.name").alias("player_name"),
            F.coalesce("s.wins", F.lit(0)).alias("wins"),
            F.coalesce("s.draws", F.lit(0)).alias("draws"),
            F.coalesce("s.losses", F.lit(0)).alias("losses"),
            F.col("s.winRate").alias("win_rate_topdeck"),
            "deck",
        )
        .withColumn("games", F.col("wins") + F.col("draws") + F.col("losses"))
        .withColumn("commanders", F.col("deck.commanders"))
        .withColumn("commander_key", commander_key_udf("commanders"))
        .withColumn("has_decklist", F.size("deck.cards") > 0)
        .cache()
    )
    _write(standings.drop("deck"), cfg.silver / "standings")

    deck_cards = (
        standings.select("tid", "deck_id", "start_date", F.explode("deck.cards").alias("c"))
        .select("tid", "deck_id", "start_date",
                F.col("c.card_name").alias("card_name"),
                normalize_udf("c.card_name").alias("card_name_norm"),
                F.col("c.quantity").alias("quantity"),
                F.col("c.section").alias("section"))
        .withColumn("is_commander", F.lower("section").isin(*parsing.COMMANDER_SECTIONS))
        # Fuera banquillo, maybeboard y "mazos" que no son el mazo principal (Unfinity)
        .filter(~F.lower("section").isin("sideboard", "maybeboard", "considering",
                                         "stickers", "sticker", "sticker sheets",
                                         "attractions", "attraction", "contraptions"))
    )
    # Reimpresiones con otro nombre -> nombre original (config/card_aliases.csv)
    aliases = parsing.load_aliases(cfg.aliases_file)
    if aliases:
        log.info("  aplicando %d alias de cartas", len(aliases))
        amap = spark.createDataFrame(
            [(k, v, parsing.normalize_card_name(v)) for k, v in aliases.items()],
            "card_name_norm string, canon_name string, canon_norm string")
        deck_cards = (deck_cards.join(F.broadcast(amap), "card_name_norm", "left")
                      .withColumn("card_name", F.coalesce("canon_name", "card_name"))
                      .withColumn("card_name_norm", F.coalesce("canon_norm", "card_name_norm"))
                      .drop("canon_name", "canon_norm"))
    _write(deck_cards, cfg.silver / "deck_cards")
    standings.unpersist()


# --------------------------------------------------------------------------- Scryfall
def build_cards(spark: SparkSession, cfg: Settings) -> None:
    raw = spark.read.schema(SCRYFALL_SCHEMA).json(str(latest_bulk_path(cfg)))

    cards = (
        raw.filter(~F.col("layout").isin(*NON_CARD_LAYOUTS))
        .select(
            "oracle_id", "name",
            normalize_udf("name").alias("card_name_norm"),
            F.to_date("released_at").alias("released_at"),
            "type_line", F.col("cmc").alias("mana_value"), "color_identity",
            F.col("legalities.commander").alias("commander_legality"),
            F.col("prices.eur").cast("double").alias("price_eur"),
            F.col("prices.usd").cast("double").alias("price_usd"),
            "scryfall_uri",
        )
    )
    # Un nombre normalizado -> una carta (priorizando las legales en Commander)
    w = Window.partitionBy("card_name_norm").orderBy(
        (F.col("commander_legality") == "legal").desc(), F.col("released_at").asc())
    cards = cards.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    _write(cards, cfg.silver / "cards")


# --------------------------------------------------------------------------- Mi mazo
def build_my_deck(spark: SparkSession, cfg: Settings) -> None:
    path = cfg.my_deck_file
    if not path.exists():
        log.warning("No existe %s; se omite silver/my_deck", path)
        return
    rows = parsing.parse_decklist_text(path.read_text(encoding="utf-8"))
    aliases = parsing.load_aliases(cfg.aliases_file)
    rows = [(parsing.apply_alias(n, aliases), q, s) for n, q, s in rows]
    data = [(n, parsing.normalize_card_name(n), q, s) for n, q, s in rows]
    df = spark.createDataFrame(data, "card_name string, card_name_norm string, quantity int, section string")
    _write(df.dropDuplicates(["card_name_norm"]), cfg.silver / "my_deck")


# --------------------------------------------------------------------------- cEDH vs casual
# Staples competitivos: en cEDH casi todos los mazos llevan muchos; en casual, casi ninguno.
CEDH_STAPLES = [
    "mana vault", "chrome mox", "mox diamond", "grim monolith", "ancient tomb",
    "force of will", "fierce guardianship", "pact of negation", "mental misstep",
    "mystic remora", "rhystic study", "demonic tutor", "vampiric tutor", "mox opal",
    "lotus petal", "jeweled lotus", "dockside extortionist", "thassa's oracle",
]
CASUAL_NAME_RE = r"(?i)casual|precon|budget|preconauta|bracket\s*[1-3]\b|\b(250|500)\b"
CEDH_NAME_RE = r"(?i)c\s?edh|competitive|competitivo"


def build_tournament_competitiveness(spark: SparkSession, cfg: Settings) -> None:
    """Índice de competitividad por torneo y clasificación is_cedh.

    is_cedh = el nombre no indica casual  Y  (el nombre dice cEDH  O  índice >= umbral)
    """
    fmt = table_format()
    tournaments = spark.read.format(fmt).load(str(cfg.silver / "tournaments"))
    deck_cards = spark.read.format(fmt).load(str(cfg.silver / "deck_cards"))
    staples = spark.createDataFrame([(s,) for s in CEDH_STAPLES], "card_name_norm string")

    per_deck = (deck_cards.select("tid", "deck_id").distinct()
                .join(deck_cards.join(F.broadcast(staples), "card_name_norm")
                      .groupBy("deck_id").agg(F.countDistinct("card_name_norm").alias("staples")),
                      "deck_id", "left")
                .fillna({"staples": 0}))
    index = per_deck.groupBy("tid").agg(
        F.avg("staples").alias("staple_index"),
        F.count("deck_id").alias("decks_with_list"))

    name = F.coalesce(F.col("tournament_name"), F.lit(""))
    result = (tournaments.select("tid", "tournament_name", "start_date", "players")
              .join(index, "tid", "left")
              .withColumn("name_says_casual", name.rlike(CASUAL_NAME_RE))
              .withColumn("name_says_cedh", name.rlike(CEDH_NAME_RE))
              .withColumn("is_cedh",
                          ~F.col("name_says_casual") & (
                              F.col("name_says_cedh")
                              | (F.coalesce("staple_index", F.lit(0.0)) >= cfg.cedh_min_staple_index))))
    _write(result, cfg.silver / "tournament_competitiveness")


def run(spark: SparkSession, cfg: Settings = default_settings) -> None:
    log.info("Silver: TopDeck")
    build_topdeck(spark, cfg)
    log.info("Silver: competitividad de torneos (cEDH vs casual)")
    build_tournament_competitiveness(spark, cfg)
    log.info("Silver: Scryfall")
    build_cards(spark, cfg)
    log.info("Silver: mi mazo")
    build_my_deck(spark, cfg)

"""Test de extremo a extremo con datos sintéticos (Bronze -> Silver -> Gold).

Usa Parquet en vez de Delta para no depender de descargar los jars de Delta.
"""
import json
import os
from datetime import datetime, timezone

import pytest

os.environ["USE_DELTA"] = "false"
pyspark = pytest.importorskip("pyspark")

from cedh_pipeline.config import Settings  # noqa: E402
from cedh_pipeline.gold import card_performance  # noqa: E402
from cedh_pipeline.silver import transform  # noqa: E402
from cedh_pipeline.spark import get_spark  # noqa: E402

TD = "~~Commanders~~\n1 Tymna the Weaver\n1 Dargo, the Shipwrecker\n~~Mainboard~~\n"


def _ts(y, m, d):
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp())


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests")
    yield s
    s.stop()


def _write_bronze(base):
    tournaments = [
        {"TID": "t1", "tournamentName": "Torneo 1", "startDate": _ts(2026, 3, 1), "format": "EDH",
         "topCut": 4, "swissNum": 5, "_ingested_at": "2026-11-28T00:00:00",
         "standings": [
             {"name": "Javi", "id": "p1", "wins": 4, "draws": 1, "losses": 0,
              "decklist": TD + "1 Sol Ring\n1 Mana Crypt\n1 Nueva Carta\n1 Cow-tapult"
                          + "\n~~Stickers~~\n1 Eldrazi Guacamole Tightrope"},
             {"name": "Ana", "id": "p2", "wins": 2, "draws": 1, "losses": 2,
              "deckObj": {"Commanders": {"Tymna the Weaver": {"count": 1}, "Dargo, the Shipwrecker": {"count": 1}},
                          "Mainboard": {"Sol Ring": {"count": 1}, "Goblin Bombardment": {"count": 1}}}},
             {"name": "Otro", "id": "p3", "wins": 3, "draws": 0, "losses": 2,
              "decklist": "~~Commanders~~\n1 Kinnan, Bonder Prodigy\n~~Mainboard~~\n1 Sol Ring"},
         ]},
        {"TID": "t2", "tournamentName": "Torneo 2", "startDate": _ts(2026, 1, 10), "format": "EDH",
         "topCut": 0, "_ingested_at": "2026-11-28T00:00:00",
         "standings": [
             {"name": "Luis", "id": "p4", "wins": 0, "draws": 0, "losses": 5,
              "decklist": TD + "1 Sol Ring"},
         ]},
    ]
    td = base / "bronze" / "topdeck" / "tournaments" / "start_month=2026-03"
    td.mkdir(parents=True)
    (td / "x.json").write_text("\n".join(json.dumps(t) for t in tournaments))

    cards = [
        {"oracle_id": "o-sol", "name": "Sol Ring", "layout": "normal", "released_at": "1993-08-05",
         "legalities": {"commander": "legal"}, "prices": {"eur": "1.5"}},
        {"oracle_id": "o-crypt", "name": "Mana Crypt", "layout": "normal", "released_at": "1996-01-01",
         "legalities": {"commander": "banned"}, "prices": {"eur": "150"}},
        # sale en febrero: el torneo de enero no debe contar en winrate_sin
        {"oracle_id": "o-new", "name": "Nueva Carta", "layout": "normal", "released_at": "2026-02-01",
         "legalities": {"commander": "legal"}, "prices": {}},
        {"oracle_id": "o-tymna", "name": "Tymna the Weaver", "layout": "normal", "released_at": "2016-11-11",
         "legalities": {"commander": "legal"}, "prices": {}},
    ]
    sc = base / "bronze" / "scryfall" / "oracle_cards" / "ingest_date=2026-11-28"
    sc.mkdir(parents=True)
    (sc / "cards.jsonl").write_text("\n".join(json.dumps(c) for c in cards))

    (base / "aliases.csv").write_text("alias,canonical\nCow-tapult,Goblin Bombardment\n")

    deck = base / "input"
    deck.mkdir()
    (deck / "my_deck.txt").write_text("1 Tymna the Weaver (CM2) 49\n1 Sol Ring\n1 Carta Que Nadie Juega\n1 Cow-tapult")


def test_end_to_end(spark, tmp_path, monkeypatch):
    _write_bronze(tmp_path)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    cfg = Settings(data_dir=tmp_path, min_games=1, min_players=1, min_decks=1, cedh_min_staple_index=0)
    import dataclasses
    cfg = dataclasses.replace(cfg, aliases_file=tmp_path / "aliases.csv")

    transform.run(spark, cfg)
    standings = spark.read.parquet(str(tmp_path / "silver" / "standings"))
    assert standings.count() == 4

    perf = {r.card: r for r in card_performance.build_card_performance(spark, cfg).collect()}

    # Sol Ring: en los 3 mazos Tymna/Dargo -> 6 victorias / 15 partidas, sin mazos "sin"
    assert perf["Sol Ring"].decks_con == 3
    assert perf["Sol Ring"].winrate_con == pytest.approx(6 / 15)
    assert perf["Sol Ring"].en_mi_mazo is True

    # Mana Crypt: solo Javi (4/5). Se ve por primera vez en marzo, así que el torneo
    # de enero (Luis) no cuenta: "sin" = Ana = 2/5
    assert perf["Mana Crypt"].winrate_con == pytest.approx(0.8)
    assert perf["Mana Crypt"].winrate_sin == pytest.approx(0.4)
    # Sol Ring está en todos los mazos: no hay grupo "sin" -> no es comparable
    assert perf["Sol Ring"].muestra_suficiente is False
    # Ninguna inclusión puede superar el 100 %
    assert all(r.inclusion is None or r.inclusion <= 1 for r in perf.values())

    # Alias: Cow-tapult (Javi) y Goblin Bombardment (Ana) cuentan como la misma carta
    assert perf["Goblin Bombardment"].decks_con == 2
    assert perf["Goblin Bombardment"].en_mi_mazo is True
    assert "Cow-tapult" not in perf

    # Las hojas de pegatinas no son cartas del mazo
    assert "Eldrazi Guacamole Tightrope" not in perf

    # FDR: q-valor >= p-valor siempre
    assert all(r.q_valor >= r.p_valor for r in perf.values() if r.q_valor is not None)

    # Nueva Carta: el torneo de enero (Luis) queda fuera por fecha de salida -> sin = Ana (2/5)
    assert perf["Nueva Carta"].winrate_sin == pytest.approx(0.4)
    assert perf["Nueva Carta"].decks_sin == 1

    # Carta de mi mazo sin datos aparece igualmente; el comandante no aparece
    assert perf["Carta Que Nadie Juega"].decks_con == 0
    assert "Tymna the Weaver" not in perf

    # Clasificación cEDH: con umbral alto y sin palabras clave, nada es cEDH
    comp = spark.read.parquet(str(tmp_path / "silver" / "tournament_competitiveness"))
    assert comp.count() == 2
    strict = Settings(data_dir=tmp_path, min_games=1, cedh_min_staple_index=99)
    transform.build_tournament_competitiveness(spark, strict)
    assert card_performance.target_decks(spark, strict).count() == 0
    transform.build_tournament_competitiveness(spark, cfg)

    # run(): escribe todas las tablas Gold y sus CSV, incluida la comparación por periodo
    card_performance.run(spark, cfg)
    for name in ["card_performance", "pair_summary", "card_performance_recent", "card_trend"]:
        assert (tmp_path / "exports" / f"{name}.csv").exists()

    # El modelo no debe romper el pipeline aunque haya muy pocos datos
    from cedh_pipeline.gold import card_model
    card_model.run(spark, cfg)

    summary = card_performance.build_pair_summary(spark, cfg).collect()
    assert {r.mes for r in summary} == {"2026-01", "2026-03"}

"""El modelo debe recuperar efectos conocidos en datos sintéticos.

- "Carta Buena" tiene un efecto real positivo.
- "Carta Neutra" y "Carta Gemela" van siempre juntas y no tienen efecto -> un paquete.
- "Carta de Buenos": sin efecto, pero la llevan sobre todo los buenos jugadores.
  En bruto parece buena; ajustando por el nivel del jugador, el efecto desaparece.
"""
import math
import os
import random

import pytest

os.environ["USE_DELTA"] = "false"
pytest.importorskip("pyspark")

from cedh_pipeline.config import Settings  # noqa: E402
from cedh_pipeline.gold import card_model  # noqa: E402
from cedh_pipeline.spark import get_spark  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests-model")
    yield s
    s.stop()


def _sigmoid(x):
    return 1 / (1 + math.exp(-x))


def test_model_recovers_known_effects(spark):
    rng = random.Random(42)
    p0 = 0.2
    base = math.log(p0 / (1 - p0))
    per_deck, dck = [], []
    for i in range(4000):
        skill = rng.gauss(0, 0.6)                    # nivel del jugador (logit, centrado)
        keys = []
        if rng.random() < 0.5:
            keys.append("buena")
        if rng.random() < 0.4:
            keys += ["neutra", "gemela"]
        if rng.random() < _sigmoid(3 * skill):       # la llevan más los buenos
            keys.append("de_buenos")
        logit = base + 1.0 * skill + (0.5 if "buena" in keys else 0.0)
        games = 5
        wins = sum(rng.random() < _sigmoid(logit) for _ in range(games))
        per_deck.append((f"d{i}", wins, games, base + skill, 0.0, keys))
        dck += [(f"d{i}", k) for k in keys]

    per_deck_df = spark.createDataFrame(
        per_deck, "deck_id string, wins long, games long, nivel_logit double, sin_historial double, keys array<string>")
    dck_df = spark.createDataFrame(dck, "deck_id string, card_key string")
    eligible = spark.createDataFrame(
        [("buena", "Carta Buena"), ("neutra", "Carta Neutra"), ("gemela", "Carta Gemela"),
         ("de_buenos", "Carta de Buenos")], "card_key string, card string")

    features = card_model.build_features(dck_df, eligible)
    names = [f[0] for f in features]
    assert "Carta Gemela + Carta Neutra" in names          # paquete detectado
    assert len(features) == 3

    cfg = Settings(fdr_alpha=0.05, model_reg_param=0.0)
    results, info = card_model.fit_card_model(spark, per_deck_df, features, p0, cfg)
    res = {r["feature"]: r for r in results}

    assert info["coef_nivel"] == pytest.approx(1.0, abs=0.2)  # recupera el efecto del nivel
    assert res["Carta Buena"]["significativo"]
    assert res["Carta Buena"]["coef"] == pytest.approx(0.5, abs=0.15)
    assert res["Carta Buena"]["efecto_ic_bajo"] > 0
    assert not res["Carta Gemela + Carta Neutra"]["significativo"]
    assert not res["Carta de Buenos"]["significativo"]       # el ajuste elimina el sesgo
    assert res["Carta de Buenos"]["efecto_ic_bajo"] < 0 < res["Carta de Buenos"]["efecto_ic_alto"]

"""Punto de entrada del pipeline.

Uso:
    python -m cedh_pipeline.run ingest     # Bronze (TopDeck + Scryfall)
    python -m cedh_pipeline.run silver
    python -m cedh_pipeline.run gold
    python -m cedh_pipeline.run model    # modelo ajustado por nivel del jugador (MLlib)
    python -m cedh_pipeline.run all
"""
from __future__ import annotations

import argparse
import logging

from cedh_pipeline.config import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline cEDH: TopDeck + Scryfall")
    parser.add_argument("step", choices=["ingest", "ingest-topdeck", "ingest-scryfall", "silver", "gold", "model", "all"])
    parser.add_argument("--force", action="store_true", help="Vuelve a descargar aunque ya exista")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s | %(message)s")

    if args.step in ("ingest", "ingest-topdeck", "all"):
        from cedh_pipeline.ingest import topdeck
        topdeck.ingest(settings, force=args.force)
    if args.step in ("ingest", "ingest-scryfall", "all"):
        from cedh_pipeline.ingest import scryfall
        scryfall.ingest(settings, force=args.force)

    if args.step in ("silver", "gold", "model", "all"):
        from cedh_pipeline.spark import get_spark
        spark = get_spark()
        if args.step in ("silver", "all"):
            from cedh_pipeline.silver import transform
            transform.run(spark, settings)
        if args.step in ("gold", "all"):
            from cedh_pipeline.gold import card_performance
            card_performance.run(spark, settings)
        if args.step in ("model", "all"):
            from cedh_pipeline.gold import card_model
            card_model.run(spark, settings)
        spark.stop()


if __name__ == "__main__":
    main()

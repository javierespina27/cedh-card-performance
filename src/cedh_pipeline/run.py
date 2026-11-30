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
import subprocess
import sys

from cedh_pipeline.config import settings

log = logging.getLogger("cedh_pipeline.run")
SPARK_STEPS = ("silver", "gold", "model")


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

    if args.step == "all":
        # Cada paso de Spark en su propio proceso: la memoria de la JVM no se devuelve
        # al sistema, y encadenar Silver + Gold + modelo en una sola sesión puede agotar
        # la memoria (en Docker / WSL el sistema mata el proceso Java).
        for step in SPARK_STEPS:
            log.info("=== %s ===", step)
            subprocess.run([sys.executable, "-m", "cedh_pipeline.run", step], check=True)
        return

    if args.step in SPARK_STEPS:
        from cedh_pipeline.spark import get_spark
        spark = get_spark()
        if args.step == "silver":
            from cedh_pipeline.silver import transform
            transform.run(spark, settings)
        elif args.step == "gold":
            from cedh_pipeline.gold import card_performance
            card_performance.run(spark, settings)
        elif args.step == "model":
            from cedh_pipeline.gold import card_model
            card_model.run(spark, settings)
        spark.stop()


if __name__ == "__main__":
    main()

"""Ingesta del bulk de Scryfall a Bronze.

Usamos `oracle_cards` (una fila por carta, no por impresión): es lo que
necesitamos para cruzar por nombre y obtener oracle_id y fecha de salida.
Scryfall pide User-Agent y Accept en las peticiones a su API.

Scryfall ofrece el bulk como JSON Lines comprimido (`jsonl_download_uri`);
si solo hubiera el formato antiguo (`download_uri`, un único array JSON),
se convierte a JSON Lines.
"""
from __future__ import annotations

import gzip
import json
import logging
import shutil
from datetime import date
from pathlib import Path

import requests

from cedh_pipeline.config import Settings, settings as default_settings

log = logging.getLogger(__name__)

BULK_INDEX_URL = "https://api.scryfall.com/bulk-data"


def _headers(cfg: Settings) -> dict:
    return {"User-Agent": cfg.scryfall_user_agent, "Accept": "application/json"}


def get_bulk_item(cfg: Settings) -> dict:
    resp = requests.get(BULK_INDEX_URL, headers=_headers(cfg), timeout=60)
    resp.raise_for_status()
    for item in resp.json()["data"]:
        if item["type"] == cfg.scryfall_bulk_type:
            return item
    raise RuntimeError(f"No existe el bulk '{cfg.scryfall_bulk_type}' en Scryfall")


def _download(url: str, dest: Path, cfg: Settings) -> None:
    with requests.get(url, headers=_headers(cfg), stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with dest.open("wb") as fh:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                fh.write(chunk)


def ingest(cfg: Settings = default_settings, force: bool = False) -> Path:
    folder = cfg.bronze / "scryfall" / cfg.scryfall_bulk_type / f"ingest_date={date.today():%Y-%m-%d}"
    out = folder / "cards.jsonl.gz"
    if out.exists() and not force:
        log.info("Scryfall: el bulk de hoy ya está descargado (%s)", out)
        return out

    item = get_bulk_item(cfg)
    folder.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")

    if item.get("jsonl_download_uri"):
        url = item["jsonl_download_uri"]
        log.info("Scryfall: descargando %s", url)
        raw = folder / "download.tmp"
        _download(url, raw, cfg)
        if url.endswith(".gz"):
            raw.replace(tmp)
        else:  # JSONL sin comprimir -> lo comprimimos
            with raw.open("rb") as src, gzip.open(tmp, "wb") as dst:
                shutil.copyfileobj(src, dst)
            raw.unlink()
    elif item.get("download_uri"):
        url = item["download_uri"]
        log.info("Scryfall: descargando %s (formato antiguo, se convierte a JSONL)", url)
        raw = folder / "download.json.tmp"
        _download(url, raw, cfg)
        with raw.open(encoding="utf-8") as fh:
            cards = json.load(fh)
        with gzip.open(tmp, "wt", encoding="utf-8") as fh:
            for card in cards:
                fh.write(json.dumps(card, ensure_ascii=False) + "\n")
        raw.unlink()
    else:
        raise RuntimeError(f"El bulk no trae URL de descarga reconocible: {list(item)}")

    tmp.replace(out)
    log.info("Scryfall: bulk guardado en %s (%.1f MB)", out, out.stat().st_size / 1e6)
    return out


def latest_bulk_path(cfg: Settings = default_settings) -> Path:
    base = cfg.bronze / "scryfall" / cfg.scryfall_bulk_type
    candidates = sorted(base.glob("ingest_date=*/cards.jsonl*"))
    if not candidates:
        raise FileNotFoundError("No hay bulk de Scryfall en Bronze. Ejecuta primero la ingesta.")
    return candidates[-1]

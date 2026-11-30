"""Ingesta del bulk de Scryfall a Bronze.

Usamos `oracle_cards` (una fila por carta, no por impresión): es lo que
necesitamos para cruzar por nombre y obtener oracle_id y tipo de carta.
Scryfall pide User-Agent y Accept en las peticiones a su API.

Scryfall ofrece el bulk como JSON Lines comprimido (`jsonl_download_uri`);
si solo hubiera el formato antiguo (`download_uri`, un único array JSON),
se convierte a JSON Lines. Se guarda siempre como `cards.jsonl.gz`, que Spark
lee directamente. Funciona igual en local que en MinIO / S3 (ver storage.py).
"""
from __future__ import annotations

import gzip
import json
import logging
import tempfile
from datetime import date

import requests

from cedh_pipeline.config import Settings, settings as default_settings
from cedh_pipeline.storage import LakePath, Storage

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


def _stream(url: str, cfg: Settings):
    resp = requests.get(url, headers=_headers(cfg), stream=True, timeout=300)
    resp.raise_for_status()
    return resp


def ingest(cfg: Settings = default_settings, force: bool = False) -> LakePath:
    storage = Storage(cfg.root)
    storage.ensure_root()
    out = (cfg.bronze / "scryfall" / cfg.scryfall_bulk_type
           / f"ingest_date={date.today():%Y-%m-%d}" / "cards.jsonl.gz")
    if storage.exists(out) and not force:
        log.info("Scryfall: el bulk de hoy ya está descargado (%s)", out)
        return out

    item = get_bulk_item(cfg)

    if item.get("jsonl_download_uri"):
        url = item["jsonl_download_uri"]
        log.info("Scryfall: descargando %s", url)
        with _stream(url, cfg) as resp, storage.open_write(out, "wb") as fh:
            if url.endswith(".gz"):
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    fh.write(chunk)
            else:  # JSONL sin comprimir -> se comprime al vuelo
                with gzip.GzipFile(fileobj=fh, mode="wb") as gz:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        gz.write(chunk)

    elif item.get("download_uri"):
        url = item["download_uri"]
        log.info("Scryfall: descargando %s (formato antiguo, se convierte a JSONL)", url)
        with tempfile.TemporaryFile() as raw:
            with _stream(url, cfg) as resp:
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    raw.write(chunk)
            raw.seek(0)
            cards = json.load(raw)
        with storage.open_write(out, "wb") as fh, gzip.GzipFile(fileobj=fh, mode="wb") as gz:
            for card in cards:
                gz.write((json.dumps(card, ensure_ascii=False) + "\n").encode("utf-8"))
    else:
        raise RuntimeError(f"El bulk no trae URL de descarga reconocible: {list(item)}")

    log.info("Scryfall: bulk guardado en %s (%.1f MB)", out, storage.size(out) / 1e6)
    return out


def latest_bulk_path(cfg: Settings = default_settings) -> str:
    storage = Storage(cfg.root)
    pattern = cfg.bronze / "scryfall" / cfg.scryfall_bulk_type / "ingest_date=*" / "cards.jsonl*"
    candidates = storage.glob(pattern)
    if not candidates:
        raise FileNotFoundError("No hay bulk de Scryfall en Bronze. Ejecuta primero la ingesta.")
    return candidates[-1]

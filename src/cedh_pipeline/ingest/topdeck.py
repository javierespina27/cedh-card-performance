"""Ingesta de torneos de TopDeck.gg a la capa Bronze.

- Divide el rango de fechas en ventanas (7 días por defecto).
- Una petición por ventana a POST /v2/tournaments, respetando el límite de 5/min.
- Reintentos con backoff exponencial ante 429 y errores 5xx.
- Idempotente: las ventanas ya descargadas se saltan, salvo las que aún pueden
  recibir torneos nuevos (las que terminan hace menos de RECENT_DAYS días).

Datos proporcionados por TopDeck.gg (https://topdeck.gg) — atribución obligatoria.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from cedh_pipeline.config import Settings, settings as default_settings

log = logging.getLogger(__name__)

RECENT_DAYS = 14
MAX_RETRIES = 5
COLUMNS = ["name", "id", "decklist", "wins", "draws", "losses", "winRate"]


def date_windows(start: date, end: date, days: int) -> list[tuple[date, date]]:
    """[(inicio, fin)] con fin exclusivo, cubriendo [start, end]."""
    windows = []
    current = start
    while current <= end:
        nxt = min(current + timedelta(days=days), end + timedelta(days=1))
        windows.append((current, nxt))
        current = nxt
    return windows


def _to_unix(d: date) -> int:
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def window_path(base: Path, start: date, end: date) -> Path:
    return base / "topdeck" / "tournaments" / f"start_month={start:%Y-%m}" / f"{start:%Y%m%d}_{end:%Y%m%d}.json"


class TopDeckClient:
    def __init__(self, cfg: Settings = default_settings, session: requests.Session | None = None):
        if not cfg.topdeck_api_key:
            raise RuntimeError("Falta TOPDECK_API_KEY. Cópiala en el fichero .env (ver .env.example).")
        self.cfg = cfg
        self.session = session or requests.Session()
        self.session.headers.update(
            {"Authorization": cfg.topdeck_api_key, "Content-Type": "application/json"}
        )
        self._last_request = 0.0

    def _throttle(self) -> None:
        wait = self.cfg.topdeck_seconds_between_requests - (time.monotonic() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.monotonic()

    def search_tournaments(self, start: date, end: date) -> list[dict]:
        body = {
            "game": self.cfg.topdeck_game,
            "format": self.cfg.topdeck_format,
            "start": _to_unix(start),
            "end": _to_unix(end) - 1,
            "participantMin": self.cfg.topdeck_participant_min,
            "columns": COLUMNS,
        }
        url = f"{self.cfg.topdeck_base_url}/v2/tournaments"

        for attempt in range(1, MAX_RETRIES + 1):
            self._throttle()
            try:
                resp = self.session.post(url, json=body, timeout=120)
            except requests.RequestException as exc:
                log.warning("Error de red (%s), intento %d/%d", exc, attempt, MAX_RETRIES)
                time.sleep(2**attempt)
                continue

            if resp.status_code == 200:
                data = resp.json()
                return data if isinstance(data, list) else data.get("data", [])
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = float(resp.headers.get("Retry-After", 15 * attempt))
                log.warning("HTTP %s, esperando %.0fs (intento %d/%d)",
                            resp.status_code, retry_after, attempt, MAX_RETRIES)
                time.sleep(retry_after)
                continue
            # 4xx distinto de 429: error de la petición, no tiene sentido reintentar
            raise RuntimeError(f"TopDeck respondió {resp.status_code}: {resp.text[:500]}")

        raise RuntimeError(f"Sin respuesta válida tras {MAX_RETRIES} intentos ({start}–{end}).")


def ingest(cfg: Settings = default_settings, force: bool = False) -> int:
    """Descarga todas las ventanas pendientes. Devuelve el nº de torneos guardados."""
    client = TopDeckClient(cfg)
    today = date.today()
    total = 0

    windows = date_windows(cfg.ingest_start, cfg.ingest_end, cfg.ingest_window_days)
    log.info("TopDeck: %d ventanas de %s a %s", len(windows), cfg.ingest_start, cfg.ingest_end)

    for start, end in windows:
        path = window_path(cfg.bronze, start, end)
        is_recent = (today - end).days < RECENT_DAYS
        if path.exists() and not force and not is_recent:
            log.info("  %s–%s ya descargada, se salta", start, end)
            continue

        tournaments = client.search_tournaments(start, end)
        ingested_at = datetime.now(timezone.utc).isoformat()
        for t in tournaments:
            t["_ingested_at"] = ingested_at

        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        # JSON Lines: un torneo por línea -> Spark lo lee en paralelo sin multiLine
        with tmp.open("w", encoding="utf-8") as fh:
            for t in tournaments:
                fh.write(json.dumps(t, ensure_ascii=False) + "\n")
        tmp.replace(path)  # escritura atómica

        total += len(tournaments)
        log.info("  %s–%s: %d torneos", start, end, len(tournaments))

    return total

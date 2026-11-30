"""Configuración central del pipeline, leída de variables de entorno (.env)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from cedh_pipeline.storage import LakePath

try:  # python-dotenv es opcional: en Docker las variables ya vienen del compose
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    # --- TopDeck ---
    topdeck_api_key: str | None = field(default_factory=lambda: _env("TOPDECK_API_KEY"))
    topdeck_base_url: str = "https://topdeck.gg/api"
    topdeck_game: str = field(default_factory=lambda: _env("TOPDECK_GAME", "Magic: The Gathering"))
    topdeck_format: str = field(default_factory=lambda: _env("TOPDECK_FORMAT", "EDH"))
    topdeck_participant_min: int = field(
        default_factory=lambda: int(_env("TOPDECK_PARTICIPANT_MIN", "16"))
    )
    # La búsqueda masiva permite 5 peticiones/minuto -> 1 cada 13 s para ir con margen
    topdeck_seconds_between_requests: float = field(
        default_factory=lambda: float(_env("TOPDECK_SECONDS_BETWEEN_REQUESTS", "13"))
    )
    ingest_start: date = field(
        default_factory=lambda: date.fromisoformat(_env("INGEST_START", "2026-01-01"))
    )
    ingest_end: date = field(
        default_factory=lambda: date.fromisoformat(_env("INGEST_END", date.today().isoformat()))
    )
    ingest_window_days: int = field(default_factory=lambda: int(_env("INGEST_WINDOW_DAYS", "7")))

    # --- Scryfall ---
    scryfall_bulk_type: str = field(default_factory=lambda: _env("SCRYFALL_BULK_TYPE", "oracle_cards"))
    scryfall_user_agent: str = field(
        default_factory=lambda: _env("SCRYFALL_USER_AGENT", "cedh-card-performance/0.1")
    )

    # --- Análisis ---
    target_commanders: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            c.strip()
            for c in _env("TARGET_COMMANDERS", "Tymna the Weaver;Dargo, the Shipwrecker").split(";")
            if c.strip()
        )
    )
    min_games: int = field(default_factory=lambda: int(_env("MIN_GAMES", "30")))
    min_players: int = field(default_factory=lambda: int(_env("MIN_PLAYERS", "10")))
    min_decks: int = field(default_factory=lambda: int(_env("MIN_DECKS", "30")))
    fdr_alpha: float = field(default_factory=lambda: float(_env("FDR_ALPHA", "0.05")))
    recent_days: int = field(default_factory=lambda: int(_env("RECENT_DAYS", "90")))
    # Regularización L2 del modelo (0 = sin regularizar, necesario para p-valores)
    model_reg_param: float = field(default_factory=lambda: float(_env("MODEL_REG_PARAM", "0")))
    # Clasificación cEDH: media de staples competitivos por mazo en el torneo
    cedh_min_staple_index: float = field(
        default_factory=lambda: float(_env("CEDH_MIN_STAPLE_INDEX", "6"))
    )
    only_cedh: bool = field(default_factory=lambda: _env("ONLY_CEDH", "true").lower() == "true")
    gold_from: str | None = field(default_factory=lambda: _env("GOLD_FROM"))  # YYYY-MM-DD
    gold_to: str | None = field(default_factory=lambda: _env("GOLD_TO"))

    # --- Alias de cartas (reimpresiones con otro nombre) ---
    aliases_file: Path = field(
        default_factory=lambda: Path(_env("CARD_ALIASES_FILE", "config/card_aliases.csv"))
    )

    # --- Rutas ---
    # data_dir: carpeta local de trabajo (entradas y CSV para Power BI)
    data_dir: Path = field(default_factory=lambda: Path(_env("DATA_DIR", "data")))
    # lake_root: dónde viven Bronze/Silver/Gold. Vacío = data_dir; o "s3a://bucket" (MinIO / S3)
    lake_root: str | None = field(default_factory=lambda: _env("LAKE_ROOT"))

    @property
    def root(self) -> str:
        return self.lake_root or str(self.data_dir)

    @property
    def bronze(self) -> LakePath:
        return LakePath(self.root) / "bronze"

    @property
    def silver(self) -> LakePath:
        return LakePath(self.root) / "silver"

    @property
    def gold(self) -> LakePath:
        return LakePath(self.root) / "gold"

    @property
    def exports(self) -> Path:
        return Path(_env("EXPORTS_DIR", str(self.data_dir / "exports")))

    @property
    def my_deck_file(self) -> Path:
        return Path(_env("MY_DECK_FILE", str(self.data_dir / "input" / "my_deck.txt")))


settings = Settings()

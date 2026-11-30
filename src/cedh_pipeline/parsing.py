"""Funciones puras de parseo (sin Spark) para que se puedan testear fácilmente.

TopDeck entrega cada mazo de dos formas posibles:
  * `deckObj`: JSON estructurado con secciones ("Commanders", "Mainboard", ...).
    La documentación no fija el formato interno, así que aceptamos tanto
    {"Carta": 1} como {"Carta": {"count": 1, ...}}.
  * `decklist`: texto con cabeceras tipo ~~Commanders~~ / ~~Mainboard~~
    y líneas "1 Sol Ring" (o una URL, que no se puede parsear).
"""
from __future__ import annotations

import json
import re
import unicodedata

COMMANDER_SECTIONS = {"commanders", "commander"}
NON_CARD_SECTIONS = {"metadata", "meta", "info"}

_HEADING_RE = re.compile(r"^\s*~~\s*(?P<section>.+?)\s*~~\s*$")
_CARD_LINE_RE = re.compile(r"^\s*(?P<qty>\d+)\s*x?\s+(?P<name>.+?)\s*$", re.IGNORECASE)
# Sufijos de exportación de Moxfield/Archidekt: "(MH2) 123", "*F*", "#etiqueta", "[Categoría]"
_EXPORT_SUFFIX_RE = re.compile(r"\s+(\([A-Za-z0-9]{2,6}\)(\s+[\w\-★]+)?|\*[A-Z]+\*|#\S+|\[[^\]]*\])")


def normalize_card_name(name: str | None) -> str | None:
    """Clave de cruce: minúsculas, sin tildes, solo la cara frontal, espacios colapsados.

    "Fire // Ice" -> "fire"; "Lim-Dûl's Vault" -> "lim-dul's vault".
    """
    if not name:
        return None
    front = name.split("//")[0]
    front = unicodedata.normalize("NFKD", front)
    front = "".join(ch for ch in front if not unicodedata.combining(ch))
    front = front.replace("’", "'")
    return re.sub(r"\s+", " ", front).strip().lower() or None


def clean_export_line_name(name: str) -> str:
    """Quita set, número de colección, foil y etiquetas de una línea exportada."""
    # cortar en el primer sufijo reconocible
    match = _EXPORT_SUFFIX_RE.search(name)
    if match:
        name = name[: match.start()]
    return name.strip()


def _as_count(value) -> int:
    if isinstance(value, bool):
        return 1
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, dict):
        for key in ("count", "quantity", "qty"):
            if key in value:
                try:
                    return int(value[key])
                except (TypeError, ValueError):
                    pass
    return 1


def parse_deck_obj(deck_obj: str | dict | None) -> list[tuple[str, int, str]]:
    """Devuelve [(nombre_carta, cantidad, sección)] desde deckObj."""
    if deck_obj in (None, "", "null"):
        return []
    if isinstance(deck_obj, str):
        try:
            deck_obj = json.loads(deck_obj)
        except json.JSONDecodeError:
            return []
    if not isinstance(deck_obj, dict):
        return []

    cards: list[tuple[str, int, str]] = []
    for section, content in deck_obj.items():
        section_name = str(section).strip()
        if section_name.lower() in NON_CARD_SECTIONS:
            continue
        if isinstance(content, dict):
            for card_name, value in content.items():
                cards.append((str(card_name).strip(), _as_count(value), section_name))
        elif isinstance(content, list):
            for item in content:
                if isinstance(item, str):
                    cards.append((item.strip(), 1, section_name))
                elif isinstance(item, dict) and item.get("name"):
                    cards.append((str(item["name"]).strip(), _as_count(item), section_name))
    return [c for c in cards if c[0]]


def parse_decklist_text(text: str | None, default_section: str = "Mainboard") -> list[tuple[str, int, str]]:
    """Parsea texto tipo '~~Commanders~~\\n1 Tymna the Weaver\\n~~Mainboard~~\\n1 Sol Ring'.

    También sirve para exportaciones de Moxfield en texto plano.
    """
    if not text or text.strip().lower().startswith(("http://", "https://")):
        return []

    # TopDeck a veces envía los saltos de línea como el texto literal "\\n"
    text = text.replace("\\r\\n", "\n").replace("\\n", "\n")

    section = default_section
    cards: list[tuple[str, int, str]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("//"):
            continue
        heading = _HEADING_RE.match(line)
        if heading:
            section = heading.group("section").strip()
            continue
        # Cabeceras sueltas estilo Moxfield/Arena: "Commander", "Deck", "Sideboard"
        if line.lower() in {"commander", "commanders", "deck", "mainboard", "sideboard", "maybeboard"}:
            section = {"deck": "Mainboard"}.get(line.lower(), line.capitalize())
            continue
        card = _CARD_LINE_RE.match(line)
        if card:
            name = clean_export_line_name(card.group("name"))
            if name:
                cards.append((name, int(card.group("qty")), section))
    return cards


def parse_deck(deck_obj, decklist_text) -> list[tuple[str, int, str]]:
    """Prioriza deckObj y, si no hay, usa el texto."""
    return parse_deck_obj(deck_obj) or parse_decklist_text(decklist_text)


def extract_commanders(cards: list[tuple[str, int, str]], leader: str | None = None) -> list[str]:
    """Comandantes ordenados alfabéticamente (para comparar parejas sin importar el orden)."""
    commanders = sorted({name for name, _, section in cards if section.lower() in COMMANDER_SECTIONS})
    if not commanders and leader:
        commanders = sorted({part.strip() for part in re.split(r"\s+/\s+|\s*\|\s*", leader) if part.strip()})
    return commanders


def load_aliases(path) -> dict[str, str]:
    """Lee alias,canonical -> {nombre_normalizado_del_alias: nombre_canónico}."""
    import csv
    from pathlib import Path

    p = Path(path)
    if not p.exists():
        return {}
    with p.open(encoding="utf-8") as fh:
        lines = [line for line in fh if line.strip() and not line.lstrip().startswith("#")]
    aliases = {}
    for row in csv.DictReader(lines):
        alias, canonical = (row.get("alias") or "").strip(), (row.get("canonical") or "").strip()
        if alias and canonical:
            aliases[normalize_card_name(alias)] = canonical
    return aliases


def apply_alias(name: str, aliases: dict[str, str]) -> str:
    return aliases.get(normalize_card_name(name), name)


def commander_key(commanders: list[str] | tuple[str, ...]) -> str:
    """Clave estable de la pareja: nombres normalizados, ordenados y unidos por ' + '."""
    return " + ".join(sorted(filter(None, (normalize_card_name(c) for c in commanders))))

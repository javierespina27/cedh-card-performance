import pytest

from cedh_pipeline import parsing
from cedh_pipeline.gold.card_performance import wilson_interval
from cedh_pipeline.ingest.topdeck import date_windows
from datetime import date


def test_normalize_card_name():
    assert parsing.normalize_card_name("Fire // Ice") == "fire"
    assert parsing.normalize_card_name("Lim-Dûl's Vault") == "lim-dul's vault"
    assert parsing.normalize_card_name("  Sol   Ring ") == "sol ring"
    assert parsing.normalize_card_name(None) is None


def test_parse_decklist_text_topdeck():
    text = "~~Commanders~~\n1 Tymna the Weaver\n1 Dargo, the Shipwrecker\n~~Mainboard~~\n1 Sol Ring\n1 Mana Crypt"
    cards = parsing.parse_decklist_text(text)
    assert ("Tymna the Weaver", 1, "Commanders") in cards
    assert ("Sol Ring", 1, "Mainboard") in cards
    assert parsing.extract_commanders(cards) == ["Dargo, the Shipwrecker", "Tymna the Weaver"]


def test_parse_moxfield_export():
    text = "Commander\n1 Tymna the Weaver (CM2) 49\n\nDeck\n1 Sol Ring (LTC) 284 *F*\n1x Fire // Ice (MH2) 290"
    cards = parsing.parse_decklist_text(text)
    names = [c[0] for c in cards]
    assert names == ["Tymna the Weaver", "Sol Ring", "Fire // Ice"]
    assert cards[0][2] == "Commander"


def test_parse_decklist_url_returns_empty():
    assert parsing.parse_decklist_text("https://moxfield.com/decks/abc") == []


def test_parse_deck_obj_variants():
    simple = '{"Commanders": {"Tymna the Weaver": 1}, "Mainboard": {"Sol Ring": 1}}'
    nested = {"Commanders": {"Tymna the Weaver": {"id": "x", "count": 1}}, "Mainboard": {"Sol Ring": {"count": 1}}}
    for obj in (simple, nested):
        cards = parsing.parse_deck_obj(obj)
        assert ("Sol Ring", 1, "Mainboard") in cards
        assert parsing.extract_commanders(cards) == ["Tymna the Weaver"]


def test_parse_deck_prefers_obj_and_falls_back_to_text():
    assert parsing.parse_deck('{"Mainboard": {"Sol Ring": 1}}', "1 Mana Crypt")[0][0] == "Sol Ring"
    assert parsing.parse_deck(None, "1 Mana Crypt")[0][0] == "Mana Crypt"


def test_commander_key_order_independent():
    a = parsing.commander_key(["Tymna the Weaver", "Dargo, the Shipwrecker"])
    b = parsing.commander_key(["Dargo, the Shipwrecker", "Tymna the Weaver"])
    assert a == b == "dargo, the shipwrecker + tymna the weaver"


def test_leader_fallback():
    assert parsing.extract_commanders([], "Tymna the Weaver / Dargo, the Shipwrecker") == [
        "Dargo, the Shipwrecker", "Tymna the Weaver"]


def test_aliases(tmp_path):
    f = tmp_path / "aliases.csv"
    f.write_text("# comentario\nalias,canonical\nCow-tapult,Goblin Bombardment\n", encoding="utf-8")
    aliases = parsing.load_aliases(f)
    assert parsing.apply_alias("Cow-tapult", aliases) == "Goblin Bombardment"
    assert parsing.apply_alias("cow-tapult", aliases) == "Goblin Bombardment"
    assert parsing.apply_alias("Sol Ring", aliases) == "Sol Ring"
    assert parsing.load_aliases(tmp_path / "no_existe.csv") == {}


def test_benjamini_hochberg():
    from cedh_pipeline.gold.card_performance import benjamini_hochberg
    q = benjamini_hochberg([0.01, 0.04, 0.03, 0.2])
    assert q[0] == pytest.approx(0.04)
    assert q[1] == pytest.approx(0.04 * 4 / 3)
    assert q[2] == pytest.approx(0.04 * 4 / 3)
    assert q[3] == pytest.approx(0.2)
    assert benjamini_hochberg([]) == []


def test_wilson_interval():
    low, high = wilson_interval(25, 100)
    assert 0.17 < low < 0.18 and 0.34 < high < 0.35
    low, high = wilson_interval(3, 5)   # muestra pequeña -> intervalo enorme
    assert high - low > 0.6


def test_date_windows_cover_range():
    w = date_windows(date(2026, 1, 1), date(2026, 1, 20), 7)
    assert w[0] == (date(2026, 1, 1), date(2026, 1, 8))
    assert w[-1][1] == date(2026, 1, 21)

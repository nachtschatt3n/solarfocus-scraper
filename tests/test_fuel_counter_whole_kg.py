"""The fuel counter prints whole kilograms ("947 kg"). parse_value's
dropped-decimal heuristic (3 digits, no dot, > 200 -> "NN.N") must not apply to
it: from 2026-11-05, once the counter passed 200 kg, 201 was published as 20.1
and 947 as 94.7, the decrease guard held the old baseline, and Home Assistant
sat at 200.0 for four weeks."""
from pathlib import Path

import pytest
from PIL import Image

import main as m

FIX = Path(__file__).parent / "fixtures" / "screen_betriebsstunden_p2_947kg.png"


@pytest.mark.parametrize("raw,expected", [("201", 201.0), ("947", 947.0), ("999", 999.0),
                                          ("1203", 1203.0), ("154", 154.0)])
def test_whole_kg_three_digit_reads_are_not_reinterpreted(raw, expected):
    assert m.parse_value(raw, "float", whole=True) == expected


def test_decimal_fields_keep_the_dropped_decimal_repair():
    assert m.parse_value("357", "float") == 35.7


def test_fuel_counter_is_declared_whole():
    assert m.COUNTER_DISPLAY_DECIMALS["pelletsverbrauch_kg"] == 0


def test_live_frame_reads_947_kg_through_the_real_ocr_path():
    img = Image.open(FIX).convert("RGB")
    out = m._ocr_all({"betriebsstunden_p2": img})
    assert out["pelletsverbrauch_kg"] == 947.0
    assert out["pelletsverbrauch_seit"] == "25.10.2026"

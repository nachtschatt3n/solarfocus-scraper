"""A lone single-digit outside temperature ("9 °C", rain-cloud icon beside it)
read as empty under --psm 7 with the unit excluded, so outside_temperature went
unavailable for hours on 2026-12-19 (and for ~7 h on 2026-11-02). --psm 6 reads
it. The two-digit read must not change."""
from pathlib import Path

from PIL import Image

import main as m

FIX = Path(__file__).parent / "fixtures"


def _read(name):
    img = Image.open(FIX / name).convert("RGB")
    return m._ocr_all({"main": img})["outside_temperature"]


def test_single_digit_with_weather_icon_reads():
    assert _read("miss_outside_temperature_9.png") == 9.0


def test_two_digit_read_unchanged():
    assert _read("screen_main_alarm_banner.png") == 11.0


def test_field_uses_psm6_and_excludes_the_unit_glyph():
    sp = m.BBOXES["outside_temperature"]
    assert "--psm 6" in sp.config
    assert sp.bbox[0] + sp.bbox[2] <= 600      # "°" starts at x=607

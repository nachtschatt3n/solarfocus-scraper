#!/usr/bin/env python3
"""The heater resets its own fuel counter; the scraper must follow, not refuse.

2026-10-25: at a pellet delivery the counter on the panel was reset. The row
reads "ungef. Pelletsverbrauch (+/- 15%)  25.10.2026  19 kg": a reset DATE next
to a value counting up from zero. The value went 16_6xx -> 1 -> 2 -> 19, and
for a day every cycle rejected it (bounds first, and once the floor is lifted
the bounded-decrease guard would reject it forever), so the fuel meters stopped
updating and each cycle ran its sanity retry.

A reset is a real event, but a misread can look just like one, so it is only
accepted when the date printed beside the value is NEW — a misread cannot
change the date — and the figure has held steady for N cycles.

Run: python tests/test_counter_reset.py  or  pytest tests/
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from PIL import Image  # noqa: E402

import main as m  # noqa: E402

F, S = "pelletsverbrauch_kg", "pelletsverbrauch_seit"
FIXTURE = ROOT / "tests" / "fixtures" / "screen_betriebsstunden_p2_counter_reset.png"
N = m.DELTA_CONFIRM_THRESHOLD


def _d(days_ago: int) -> str:
    return (datetime.now() - timedelta(days=days_ago)).strftime("%d.%m.%Y")


class _Broker:
    def __init__(self, prev: dict):
        self._prev = {k: str(v) for k, v in prev.items()}

    def get_last(self, field):
        return self._prev.get(field)


def _reset():
    m._RESET_CONFIRM.clear(); m._DECREASE_CONFIRM.clear(); m._DELTA_CONFIRM.clear()
    m._LAST_ACCEPTED_TS.clear()


def _cycle(prev, val, since, last_since=None, override=True):
    values = {F: val, S: since}
    b = {F: prev}
    if last_since:
        b[S] = last_since
    return m._sanity_check(values, _Broker(b), allow_delta_override=override)


# -- the panel frame -------------------------------------------------------

def test_the_real_frame_reads_value_and_reset_date():
    img = Image.open(FIXTURE).convert("RGB")
    out = m._ocr_all({"betriebsstunden_p2": img})
    assert out[F] == 19.0
    assert out[S] == "25.10.2026"


def test_date_text_is_normalised_or_dropped():
    assert m._normalise_date_text("25.10.2026") == "25.10.2026"
    assert m._normalise_date_text(" 25.10.2026 h") == "25.10.2026"
    assert m._normalise_date_text("25.13.2026") is None      # not a date
    assert m._normalise_date_text("garbage") is None
    assert m._normalise_date_text(None) is None


# -- confirmation ----------------------------------------------------------

def test_a_new_reset_date_is_confirmed_after_n_cycles():
    """The 2026-10-25 case, with the date as a first-ever read (no retained
    date yet) that falls within the recent window."""
    _reset()
    since = _d(1)
    for i in range(N - 1):
        rej = _cycle(16_650.0, 1.0 + i, since)
        assert F in rej and S in rej, f"cycle {i + 1}: must still be pending"
    assert _cycle(16_650.0, 1.0 + N - 1, since) == {}, "confirmed on cycle N"


def test_the_date_is_held_back_with_the_value():
    """The date must never be published ahead of the value it describes, or a
    restart mid-episode would see a new date beside the old value."""
    _reset()
    rej = _cycle(16_650.0, 1.0, _d(1))
    assert S in rej and "held" in rej[S]


def test_a_dropped_digit_misread_is_not_a_reset():
    """6_348 beside the OLD date: the date did not change, so this is a misread."""
    _reset()
    for _ in range(N + 3):
        rej = _cycle(16_348.0, 348.0, "02.04.2026", last_since="02.04.2026")
        assert F in rej and "not confirmable" in rej[F]


def test_an_old_date_with_no_history_does_not_qualify():
    """First deploy, nothing retained: a date months old beside a tiny value
    is a misread of the real, old-dated counter, not a fresh reset."""
    _reset()
    for _ in range(N + 3):
        rej = _cycle(16_348.0, 19.0, _d(120))
        assert F in rej and "not confirmable" in rej[F]


def test_a_future_or_garbled_date_never_qualifies():
    _reset()
    future = (datetime.now() + timedelta(days=3)).strftime("%d.%m.%Y")
    for since in (future, None, "xx.yy.zzzz"):
        rej = _cycle(16_348.0, 19.0, since)
        assert F in rej and "not confirmable" in rej[F]


def test_an_unchanged_or_older_date_does_not_qualify():
    _reset()
    rej = _cycle(16_348.0, 19.0, _d(30), last_since=_d(1))
    assert "not confirmable" in rej[F]


def test_a_large_value_is_never_a_fresh_reset():
    """A counter that has just been reset cannot already read thousands."""
    _reset()
    rej = _cycle(16_650.0, 6_650.0, _d(1))
    assert "not confirmable" in rej[F]


def test_the_figure_must_hold_steady_during_confirmation():
    """19, then 600, then 5: not the same counter counting up."""
    _reset()
    _cycle(16_650.0, 19.0, _d(1))
    _cycle(16_650.0, 600.0, _d(1))
    rej = _cycle(16_650.0, 5.0, _d(1))
    assert F in rej, "must not have confirmed"


def test_only_the_first_pass_is_not_counted():
    """_sanity_check runs twice a cycle; only the retry pass may advance the
    confirmation, or N would really mean N/2."""
    _reset()
    for _ in range(10):
        assert F in _cycle(16_650.0, 1.0, _d(1), override=False)
    assert F in _cycle(16_650.0, 1.0, _d(1))     # first counted pass: 1 of N


def test_after_a_reset_the_new_baseline_behaves_normally():
    """Once re-baselined at ~19 kg, ordinary growth is accepted and a fresh
    16_xxx misread is rejected as an impossible jump."""
    _reset()
    assert _cycle(19.0, 24.0, _d(1), last_since=_d(1)) == {}
    rej = _cycle(24.0, 16_650.0, _d(1), last_since=_d(1))
    assert F in rej


def test_other_counters_have_no_reset_path():
    """Run-hour meters never legitimately drop; only the fuel counter can."""
    _reset()
    values = {"einschub_h": 100.0}
    rej = m._sanity_check(values, _Broker({"einschub_h": 6600.0}), allow_delta_override=True)
    assert "einschub_h" in rej and "not confirmable" in rej["einschub_h"]


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn(); print(f"PASS {name}")
            except AssertionError as exc:
                failures += 1; print(f"FAIL {name}: {exc}")
    print("ALL PASS" if not failures else f"{failures} FAILED")
    raise SystemExit(1 if failures else 0)

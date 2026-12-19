"""Solarfocus pellet^top VNC scraper.

CLI subcommands for development + a production `run` loop. See README.md.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import os
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from html import escape as html_escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from typing import Any, Optional

import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from PIL import Image
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pythonjsonlogger import jsonlogger
from vncdotool import api as vnc_api

# =============================================================================
# Calibration — measured against the real heater on 2026-04-19 (640x480 VNC).
# =============================================================================

# Tesseract config strings. Numeric whitelist + 2x LANCZOS upscale gives reliable
# reads on the small UI font.
FIELD_NUM = "--psm 7 -c tessedit_char_whitelist=0123456789.,-"
FIELD_TEXT = "--psm 7"
# Short single-word button captions ("Aus"/"Ein", "AUTO"/"MAN"). psm 8 prevents
# tesseract from hallucinating trailing "B"/"." artifacts out of the button's
# rounded-rectangle border, which psm 7 tokenizes as an extra word.
FIELD_WORD = "--psm 8"
# Multi-line German prose inside an alert modal — psm 6 treats the crop as
# a block of text, keeping newlines in the OCR output.
FIELD_PARAGRAPH = "--psm 6"

# Bounding boxes inside the alert_modal screen. Not part of the BBOXES dict
# because they're not published as regular sensors — they fire out-of-band when
# a modal is detected, via run_cycle's _handle_alert_modal().
ALERT_TITLE_BBOX = (20, 5, 600, 28)
ALERT_BODY_BBOX  = (40, 140, 560, 180)

# The red alarm banner in the `main` header, between the date and the clock —
# the panel's "HotAlarm" band (manual: "jede Maske oben Mitte", though in
# practice this firmware paints it on `main` only).
#
# This is a SECOND, independent fault surface, and conflating it with the
# alert-modal machinery is what hid alarm 14 on 2026-09-06. A DIALOG is
# transient: it pops when the fault fires and is gone once anyone backs out of
# it, so `_handle_alert_modal` legitimately saw nothing and `alert/active`
# honestly read `off`. The BANNER persists for as long as the fault does. If
# you want Home Assistant to know the heater is in alarm, this is the surface
# that has to be read -- the boiler sat switched off with an empty store for
# over six hours and nothing was published, because we were only watching for
# a dialog that had already been dismissed.
ALARM_BANNER_BBOX = (145, 8, 369, 24)

# The band splits into a message NUMBER and its text, and they need separate
# OCR passes: across every framing tried, a single full-width --psm 7 read
# silently drops the leading number ("14  max. Saug - Laufzeit erreicht" comes
# back as "max. Saug - Laufzeit erreicht"), the same segmentation behaviour
# that made outside_temperature and ww_ist_temp digit-only boxes. The number is
# the stable identifier — text wording can change with firmware, "14" maps to
# manual §5.8 forever — so it is worth the second pass.
ALARM_BANNER_CODE_BBOX = (145, 8,  40, 24)
ALARM_BANNER_TEXT_BBOX = (185, 8, 329, 24)

# Fraction of the banner box that must be saturated red before we treat it as
# present. Without alarms the same strip is plain grey header chrome, and
# OCR'ing it unconditionally would publish noise; the colour test is what makes
# absence unambiguous. 0.25 is loose enough for the white text that covers much
# of the band, tight enough that grey chrome never reaches it.
ALARM_BANNER_RED_FRACTION = 0.25

# What the sensor reads when the heater is healthy.
#
# Publishing None here instead was a mistake: a None lands in neither `accepted`
# nor `rejected`, so the healthy case counted as a MISSING field every cycle and
# would have tripped FIELD_UNAVAILABLE_AFTER_CYCLES — leaving the brand-new
# alarm sensor permanently `unavailable` in Home Assistant except during a
# fault, and logging a field_unavailable transition for it. Worse, it made "no
# alarm" and "OCR could not read the banner" indistinguishable in the logs, in
# the very sensor added to close an observability gap.
#
# A concrete value avoids all of that, and it is honest: the colour gate makes
# absence definitive rather than inferred, so we are not guessing when we say
# this. An unreadable red band returns "Alarm (unreadable)" and never this.
# Automations key off `state != "OK"`.
ALARM_BANNER_NONE = "OK"

# "Lagerraum befüllt" — the button the heater asks you to press after topping
# up the pellet store. It is a text-labelled button on the probe screen, NOT
# the acknowledge control in the alert dialog (see the SCREENS["alert_modal"]
# comment for how those two got confused).
#
# This is the one control we press on a human's explicit instruction, never on
# our own initiative: it tells the boiler its store has been refilled, and
# saying that falsely would have it auger into an empty room.
LAGERRAUM_BEFUELLT_SCREEN = "automatische_saugsondenumschalteinheit"
LAGERRAUM_BEFUELLT_XY = (109, 274)

# A command is a one-shot instruction, not a state. Anything older than this is
# dropped unexecuted: MQTT replays retained messages to new subscribers, and a
# pod restart hours later must not resurrect a button press the operator made
# this morning. The command topic is published non-retained for the same
# reason; this is the belt to that suspenders.
COMMAND_MAX_AGE_SECONDS = 900.0

# Navigation as a state machine.
#
# Each `Screen` has a small distinctive region whose sha256 is the screen's
# fingerprint, plus a `parent` pointer (the screen reached via the back arrow).
# `EDGES[(src, dst)] = (x, y)` defines forward taps. `navigate_to(target)` does
# BFS over both forward edges and back edges (parent pointers), so any starting
# state can reach any target.
#
# Empty `expected_hash` means "not yet calibrated" — the screen is reachable as
# a navigation target via parent links, but `_identify_screen` won't match it.

# Top-left back arrow — used on most screens. Some screens override via Screen.back_xy.
BACK_ARROW_XY = (35, 30)

@dataclass
class Screen:
    hash_region: tuple[int, int, int, int]
    expected_hash: str
    parent: Optional[str] = None  # screen reached by clicking back_xy
    back_xy: tuple[int, int] = BACK_ARROW_XY  # override when standard back arrow isn't present
    # OCR fallback used when `expected_hash` doesn't match. `_identify_screen`
    # OCRs `ocr_region` (defaulting to `hash_region`) and accepts the screen if
    # `ocr_text` appears as a case-insensitive substring of the decoded string.
    # This survives VNC compression jitter, firmware UI tweaks, and other
    # pixel-level noise that silently invalidated the hash. Leave ocr_text=None
    # to opt a screen out of OCR fallback (e.g. icon-only modals).
    ocr_region: Optional[tuple[int, int, int, int]] = None
    ocr_text: Optional[str] = None

SCREENS: dict[str, Screen] = {
    "main": Screen(
        hash_region=(10, 50, 80, 18),  # "V 25.080" version text
        expected_hash="8edf4269df4e29072155260831ceb67e8adf05b8bd049a4b92bd03b144a5b62c",
        parent=None,
    ),
    "auswahlmenue": Screen(
        hash_region=(85, 5, 200, 30),  # header bar text
        expected_hash="420b8d677a88f5868bb1e18a021857ddb2ad73283ee9a57acac9a886cb08299d",
        parent="main",
        ocr_text="Auswahl",  # "Auswahlmenü" — umlaut-tolerant substring
    ),
    "kundenmenue": Screen(
        hash_region=(85, 5, 200, 30),
        expected_hash="1e1ff73b4be210f3bc7998a69f1b3e9605c6c0dffb0f879f7fd3ffdec26abdaf",
        parent="auswahlmenue",
        ocr_text="Kunden",  # "Kundenmenü"
    ),
    "betriebsstunden_p1": Screen(
        hash_region=(0, 80, 160, 22),  # "Saugzuggebläse" label
        expected_hash="f90b9df97fd64ed99934dfff36eccdfbe4cccb6f87b08d80582f7809e924fc70",
        parent="kundenmenue",
        ocr_text="Saugzug",
    ),
    "betriebsstunden_p2": Screen(
        hash_region=(0, 80, 220, 22),  # "Pelletsbetrieb Teillast" label
        expected_hash="538bd98a255a7309640989d834e15e3633f2f01c9ff029db3abadfeef9847485",
        parent="kundenmenue",
        ocr_text="Pelletsbetrieb",
    ),
    "betriebsstunden_p3": Screen(
        hash_region=(85, 5, 470, 30),  # "Betriebsstundenzähler Wärmeverteilung" header
        expected_hash="ac5029cc4aea6d21720a014609bcbba0dd08ea78c04479b1efce838028f4b3d1",
        parent="kundenmenue",
        # Persistent alert banners ("Pelletsmangel im Lagerraum!" etc.) can
        # overwrite the header text, which breaks the hash and makes the
        # old header-based ocr_text ("rmeverteilung") un-findable. Move OCR
        # fallback into the body — the "RLA Pumpe" label at (~0,95) is the
        # top row of p3's heat-distribution table and unique to this page.
        ocr_region=(0, 95, 180, 28),
        ocr_text="RLA",
    ),
    "kessel": Screen(
        hash_region=(10, 215, 85, 30),  # "Kessel" label at left
        expected_hash="a9d5af96364628b8634fecb7b68f8738185b9cc503f3e7230dbfc0efada7fc9a",
        parent="auswahlmenue",
        ocr_text="Kessel",
    ),
    "heizkreise_og": Screen(
        hash_region=(270, 65, 80, 30),  # "OG" title text
        expected_hash="e111c25ac599314f79175b5fe68a832f68eb867dcb2e09fe08c29e1b7d01090e",
        parent="auswahlmenue",
        ocr_text="OG",
    ),
    "warmwasser": Screen(
        hash_region=(195, 95, 290, 28),  # "Trinkwasserspeicher 1" title
        expected_hash="3e329f2a8fe5f37caa13d1f440f83af0dd8c3eb0bcc46c9f44b9a90823921279",
        parent="auswahlmenue",
        ocr_text="Trinkwasserspeicher",
    ),
    # Alert modals — Solarfocus pops these over any screen when maintenance or
    # fault conditions fire (e.g. "KESSELREINIGUNG EMPFOHLEN!", "PELLETSMANGEL
    # IM LAGERRAUM", ...). run_cycle() OCRs the body and publishes it to MQTT
    # before dismissing.
    #
    # `back_xy` is DELIBERATELY NOT SET here, and nothing may set it: the
    # dismiss point is derived per-capture from the detected dialog geometry by
    # `_dismiss_xy_for()` / `find_info_modal()`. A fixed coordinate cannot
    # work — it used to be (320, 410), the centre of the full-screen variant's
    # OK button, which on the inset variant is empty gap between two buttons at
    # x[20,184] and x[452,616] (incident 2026-08-16). Worse, a fixed coordinate
    # cannot tell an inert pixel from an ACTION button: the inset dialog's
    # bottom-right button is the acknowledge ("quittieren") control, and
    # clicking it to escape would have released the boiler to retry the very
    # fault it was reporting.
    #
    # CORRECTED 2026-09-06. This comment, and two others below, previously
    # named that button "Lagerraum befüllt". That was wrong, and worth spelling
    # out because it is what any future click logic would reason from. The
    # service manual settles it: Abb. 93 (Alarmstatistik) captions the pair
    # "warning triangle + green check = Alarme quittieren", "triangle + red X =
    # delete inactive alarms", and Abb. 11 — the dialog for THIS heater's
    # alarm 14 "MAXIMALE SAUGZEIT ERREICHT!" — carries the same triangle+check
    # control, as does Abb. 10 for an STB fault where a pellet-store button
    # would be meaningless. The glyph is generic across alarm dialogs.
    #
    # The real "Lagerraum befüllt" is a separate, text-labelled button on the
    # `automatische_saugsondenumschalteinheit` screen, centred (109, 274). The
    # Pelletsmangel dialog's body text points the operator AT THAT SCREEN
    # ("Nach der Neubefüllung ist der Button 'Lagerraum befüllt' zu
    # betätigen!"), which is almost certainly how the mix-up started.
    #
    # The refusal below was and remains correct — only its stated reason was
    # wrong. Both buttons are state-changing and neither is ours to press
    # autonomously.
    #
    # The hash below is an exact-match fast path for ONE alert's layout, kept
    # only because it is free. It is NOT a fingerprint across alerts: the box
    # overlaps the first body text line, which changes per alert. The real
    # catch-all is the icon-SHAPE detector `looks_like_info_modal`, which
    # `_identify_screen` now runs BEFORE any hash/OCR match.
    "alert_modal": Screen(
        hash_region=(290, 50, 60, 60),  # blue info "i" icon, shared across all info alerts
        expected_hash="8168a4c150516591af7479070357376bb44c443b2efb8f1a3d00672b9dc3199e",
        parent="main",           # dismissing takes us back to underlying screen; main is a safe retry anchor
    ),
    # Live floor-heating heat-circuit screen. Reached via the right-arrow on
    # heizkreise_og. The standard back arrow at (35,30) is hidden behind the
    # highlighted radiator icon here, so we use the in-page left arrow at (45,130)
    # to step back to OG (which itself has the normal back arrow → auswahlmenue).
    "heizkreise_fbh": Screen(
        hash_region=(200, 65, 240, 30),  # "Fussbodenheizung" title
        expected_hash="15f80f0d9dc9c7f678813db6be2a91c53162bd7d6c5d2b7727759c135663c9f2",
        parent="heizkreise_og",
        back_xy=(45, 130),
        ocr_text="Fussbodenheizung",
    ),
    # Pellet-auger config + schedule. Intermediate screen between kundenmenue
    # and the probe-switching screen. The "Automatische Saugsondenumschalteinheit"
    # button in the center is the forward edge to that screen. back_xy overrides
    # the default (35,30) because these two screens have a dedicated title bar
    # at y=0-28 and the back-arrow button sits below at y=55-95 — (35,30) would
    # land in the dead grey area above the button.
    "saugaustragung": Screen(
        hash_region=(220, 2, 220, 28),  # "Saugaustragung" title
        expected_hash="be352e08d3bdc222cd5adec10064cf0a347e3a40fc6aa9117bd43b1bb308e26c",
        parent="kundenmenue",
        back_xy=(45, 80),
        ocr_text="Saugaustragung",
    ),
    # Pellet-storage probe overview. The 6 green/red squares at the bottom are
    # the per-zone fill indicators read by probe_dot_state(); the rest of the
    # screen has mode + threshold settings.
    "automatische_saugsondenumschalteinheit": Screen(
        hash_region=(85, 5, 470, 28),  # long "Automatische Saugsondenumschalteinheit" title
        expected_hash="e788065b21e3c24810a7774b525c0fafb6e39831140d6ac08b5399f3ddbe5f5c",
        parent="saugaustragung",
        back_xy=(45, 80),
        ocr_text="Saugsond",  # umlaut-free substring, tolerant of OCR on long title
    ),
}

# Forward edges: tap (x, y) on `src` to land on `dst`.
EDGES: dict[tuple[str, str], tuple[int, int]] = {
    ("main",               "auswahlmenue"):       (75,  15),   # date in header
    ("auswahlmenue",       "kundenmenue"):        (110, 130),  # solartop heater icon
    ("auswahlmenue",       "kessel"):             (245, 250),  # boiler tank icon
    ("auswahlmenue",       "heizkreise_og"):      (385, 130),  # radiator icon
    ("auswahlmenue",       "warmwasser"):         (525, 130),  # faucet icon (DHW tank)
    ("kundenmenue",        "betriebsstunden_p1"): (110, 265),  # COUNT button
    ("betriebsstunden_p1", "betriebsstunden_p2"): (575, 445),  # right arrow
    ("betriebsstunden_p2", "betriebsstunden_p3"): (575, 445),  # right arrow
    ("heizkreise_og",      "heizkreise_fbh"):     (565,  95),  # right arrow → next heat circuit
    ("kundenmenue",        "saugaustragung"):     (250, 130),  # "Saugaustragung" button, top row middle
    ("saugaustragung",     "automatische_saugsondenumschalteinheit"): (395, 333),  # full-width button under "Einmalige Saugung"
}

# Per field: which screen, where to crop, how to OCR, how to parse.
# `invert=True` flips the image before OCR — helps for white-on-blue (status bars)
# and white-on-grey (status text in heat-circuit screens).
# `engine="template"` bypasses tesseract entirely and uses deterministic
# template matching against the digit glyphs in ./templates/ — needed for
# fields where tesseract's LSTM path produces different output across CPU
# instruction sets (AVX2 vs AVX512). Only use for pure-digit fields.
@dataclass
class FieldSpec:
    screen: str
    bbox: tuple[int, int, int, int]  # x, y, w, h
    config: str                      # tesseract --psm + whitelist (unused if engine="template")
    kind: str                        # "float" | "int" | "str"
    invert: bool = False
    engine: str = "tesseract"        # "tesseract" | "template"
    lcd: bool = False                # apply Otsu binarize pipeline (for LCD-style displays
                                     # where naive 2x upscale + LSTM drops the trailing digit)

BBOXES: dict[str, FieldSpec] = {
    # main screen
    # Bboxes on the three numeric fields were very sensitive to Tesseract's
    # 2x-upscale segmentation — a 2px shift + 5px width trim made the
    # difference between "69" and a spurious "869" read on kesseltemperatur,
    # between "21.0" and "21.0." on restsauerstoffgehalt (the trailing dot
    # poisoned parse_value), and between "9" and an empty read on
    # outside_temperature (whose tight 35x25 window left no padding for
    # Tesseract's LSTM to seed from). All three were retuned 2026-04-24.
    "kesseltemperatur":     FieldSpec("main", (258, 386,  95, 24), FIELD_NUM,  "float"),
    "restsauerstoffgehalt": FieldSpec("main", (258, 414,  95, 24), FIELD_NUM,  "float"),
    # Width 60 was wide enough to include the "°C" unit suffix; tesseract
    # occasionally read the "°" + "C" as a "7" digit, producing 177 from a
    # real "17 °C" — looks like a plausible number but is an obvious bounds
    # violation. Same fix as ww_ist_temp: narrow to digit-only (45 wide).
    # --psm 6, not FIELD_NUM's 7: a lone single-digit glyph ("9 °C") reads as
    # empty under psm 7 unless the "°" is inside the box, which is what made
    # the field vanish for hours on 2026-12-19 (and 11-02). psm 6 reads it
    # with the unit excluded; two-digit values read the same under both.
    "outside_temperature":  FieldSpec("main", (550,  35,  45, 40),
                                      FIELD_NUM.replace("--psm 7", "--psm 6"), "float"),
    "status_text":          FieldSpec("main", (160, 448, 320, 28), FIELD_TEXT, "str", invert=True),
    # Betriebsstundenzähler page 1 (rows step ~35px starting at y=84)
    "saugzuggeblaese_h":          FieldSpec("betriebsstunden_p1", (430,  84, 100, 22), FIELD_NUM, "float"),
    "lambdasonde_h":              FieldSpec("betriebsstunden_p1", (430, 119, 100, 22), FIELD_NUM, "float"),
    "waermetauscherreinigung_h":  FieldSpec("betriebsstunden_p1", (430, 154, 100, 22), FIELD_NUM, "float"),
    "zuendung_h":                 FieldSpec("betriebsstunden_p1", (430, 189, 100, 22), FIELD_NUM, "float"),
    "einschub_h":                 FieldSpec("betriebsstunden_p1", (430, 224, 100, 22), FIELD_NUM, "float"),
    "saugaustragung_h":           FieldSpec("betriebsstunden_p1", (430, 256, 100, 26), FIELD_NUM, "float"),
    "ascheaustragungsschnecke_h": FieldSpec("betriebsstunden_p1", (430, 290, 100, 28), FIELD_NUM, "float"),
    # Betriebsstundenzähler page 2
    "pelletsbetrieb_teillast_h":      FieldSpec("betriebsstunden_p2", (430,  84,  95, 22), FIELD_NUM, "float"),
    "pelletsbetrieb_h":               FieldSpec("betriebsstunden_p2", (430, 119, 100, 22), FIELD_NUM, "float"),
    "anzahl_kesselstarts":            FieldSpec("betriebsstunden_p2", (430, 154, 100, 22), FIELD_NUM, "int"),
    "betriebsstunden_seit_wartung_h": FieldSpec("betriebsstunden_p2", (430, 189, 100, 22), FIELD_NUM, "float"),
    "pelletsverbrauch_kg":            FieldSpec("betriebsstunden_p2", (430, 224, 100, 22), FIELD_NUM, "float"),
    # The date the heater's own fuel counter was last reset, printed on the same
    # row ("ungef. Pelletsverbrauch (+/- 15%)  25.10.2026  19 kg"). It is what
    # tells a genuine counter reset from a misread — see COUNTER_SINCE_FIELDS.
    # Box chosen by robustness: reads "25.10.2026" in 165 of 192 candidates, and
    # in 27 of 27 shifted neighbours of this one.
    "pelletsverbrauch_seit":          FieldSpec("betriebsstunden_p2", (286, 224, 104, 28), FIELD_NUM, "str"),
    # Kessel screen
    # Same °C-suffix issue as outside_temperature / ww_ist_temp: original
    # widths included the unit text and tesseract was reading "° + C" as
    # a digit, producing artefacts like 86 (real 51) or 388 (real 38),
    # and "out of bounds" / huge-delta rejections every cycle. Tightened
    # to digit-only crops with extra vertical padding so 3-char values
    # ("100" or "-5") still fit.
    "puffer_temp_top":     FieldSpec("kessel", (335, 150,  52, 30), FIELD_NUM,  "float"),
    "puffer_temp_bottom":  FieldSpec("kessel", (317, 318,  55, 32), FIELD_NUM,  "float"),
    # Bbox retuned 2026-04-28: the dark-on-grey "Keine Anforderung an Kessel"
    # row sits at y=412-426; the old (100, 398, 440, 30) only grazed the top
    # half of the glyphs, producing OCR like "Keine AÄnforderuna an Kessel".
    "kessel_status_text":  FieldSpec("kessel", ( 60, 408, 540, 30), FIELD_TEXT, "str", invert=True),
    # Heizkreis OG screen
    # Y range covers both heat-circuit layouts: 4-row "Heizbetrieb" (value at
    # y≈325) and 3-row "Absenkbetrieb" where the Vorlaufsolltemperatur row is
    # hidden and Vorlauftemperatur shifts up to y≈320. Widened bbox captures
    # either without changing the OCR output — the digit glyphs sit centered
    # in the crop in both cases.
    # Height 26 -> 30 (2026-10-21). The 26-px box sat on an edge: a frame
    # showing a plain "33 °C" (tests/fixtures/miss_og_vorlauftemperatur_33.png,
    # captured by the /screenshot/miss endpoint) OCR'd to nothing, ~4-14x a day
    # since 10-13. Chosen by robustness, not proximity: 26 of 27 neighbouring
    # boxes (+/-2 px x/y, +/-4 px h) read every OG fixture correctly, vs 23.
    "og_vorlauftemperatur":     FieldSpec("heizkreise_og", (365, 316,  80, 30), FIELD_NUM,  "float"),
    # y was 355 h=22 until 2026-09-01: ~5px too low, clipping the digits so the
    # field read empty in HEIZBETRIEB and published nothing while HA kept showing
    # a stale retained 29.0 as if live. Vertical sweep on the committed
    # Heizbetrieb capture: dy -10..-5 all read 46 cleanly, dy -4..-2 return
    # garbage (456 / 48 / 40), dy 0..+2 empty. 348 h=26 sits mid-band with 6px
    # clearance from og_vorlauftemperatur above (ends 342) and
    # og_mischerposition below (starts 380). Sibling fbh_vorlaufsolltemperatur
    # already used y=350 — this row was simply the odd one out.
    #
    # NOTE: this field is legitimately absent in ABSENKBETRIEB — the heater
    # does not render the row at all in setback, so None is CORRECT there and
    # must stay that way. Both modes are pinned in tests/test_og_solltemp_bbox.py.
    "og_vorlaufsolltemperatur": FieldSpec("heizkreise_og", (365, 348,  80, 26), FIELD_NUM,  "float"),
    "og_mischerposition":       FieldSpec("heizkreise_og", (380, 380,  70, 22), FIELD_NUM,  "float"),
    "og_status_text":           FieldSpec("heizkreise_og", (130, 410, 360, 28), FIELD_TEXT, "str", invert=True),
    "og_heizkreis_status":      FieldSpec("heizkreise_og", ( 80, 445, 520, 22), FIELD_TEXT, "str", invert=True),
    # Warmwasser (DHW) screen
    # bbox tightened: was (165, 178, 90, 28) which included the "°C" unit text
    # to the right of the digits — tesseract read the unit + digits as one
    # blob and hallucinated "so" / dropped digits. Narrowing to digits-only
    # (65px wide, shifted +5px right) reads cleanly and still fits "70.7".
    # lcd=True applies the Otsu-binarize pipeline for the LCD-style DHW font.
    # BBOX Y-START IS LOAD-BEARING: the LCD readout box has a full-width dark
    # shadow line at y≈182-185, just above the digits (which sit ~y188-207).
    # The old box started at y=175 and swallowed that line; Otsu turned it into
    # a solid black bar fused to the digit tops, so tesseract mis-segmented and
    # dropped the 2nd digit ("75" → "7", "74" → "7"). That silently pinned
    # warmwasser_ist and kept scraper_status at "partial" (the [20,90] bound
    # rejected the bogus 7). Fix: start the crop at y=187 (below the shadow
    # bar), height 22 to cover the digits, width 72 to still exclude the "°C"
    # suffix (starts ~x245). Verified reading 75 (live) and 74 (reference) in
    # BOTH the lcd and plain pipelines — see tests/test_ocr_ww_ist_temp.py.
    # (168,187,72,22) -> (160,187,72,26) (2026-10-21). The old box ended at
    # x=240 and clipped the "°" of the unit (starts ~x=232) — the same
    # unit-glyph intrusion fixed elsewhere — and read a displayed "54" as "4"
    # (tests/fixtures/miss_ww_ist_temp_54.png); 53 bounds rejects across 10-07,
    # 10-09 and 10-13, including a 6 h hold. Chosen by robustness: 17 of 27
    # neighbouring boxes read every warmwasser fixture correctly, vs 8 of 27.
    "ww_ist_temp":   FieldSpec("warmwasser", (160, 187,  72, 26), FIELD_NUM,  "float", lcd=True),
    "ww_soll_temp":  FieldSpec("warmwasser", (460, 215, 140, 28), FIELD_NUM,  "float"),
    "ww_modus":      FieldSpec("warmwasser", (290, 365, 150, 25), FIELD_TEXT, "str"),
    # Betriebsstundenzähler page 3 — Wärmeverteilung (heat distribution counters).
    # og_h and fussbodenheizung_h use engine="template": tesseract's LSTM path
    # produces different output on AVX2 (NUC14 nodes) vs AVX512 (dev host),
    # consistently misreading these two rows. Template matching bypasses the
    # LSTM entirely and is CPU-independent.
    "rla_pumpe_h":         FieldSpec("betriebsstunden_p3", (410,  95, 140, 28), FIELD_NUM, "float"),
    "og_h":                FieldSpec("betriebsstunden_p3", (410, 135, 140, 28), FIELD_NUM, "float", engine="template"),
    "fussbodenheizung_h":  FieldSpec("betriebsstunden_p3", (410, 165, 140, 28), FIELD_NUM, "float", engine="template"),
    # Heizkreis Fussbodenheizung (live floor-heating circuit) — rows ~5px higher than OG
    # Bbox retuned twice on 2026-04-28: the original (365, 320, 80, 22)
    # was returning None on every read; (360, 322, 90, 30) read "1" instead
    # of "31" because the 90-px width truncated the leading digit on the
    # production capture. (355, 320, 110, 30) is wide enough to reliably
    # catch both digits and verifies cleanly against captures showing
    # values 31 and 33.
    "fbh_vorlauftemperatur":     FieldSpec("heizkreise_fbh", (355, 320, 110, 30), FIELD_NUM,  "float"),
    "fbh_vorlaufsolltemperatur": FieldSpec("heizkreise_fbh", (365, 350, 80, 24), FIELD_NUM,  "float"),
    "fbh_mischerposition":       FieldSpec("heizkreise_fbh", (365, 378, 80, 22), FIELD_NUM,  "float"),
    "fbh_status_text":           FieldSpec("heizkreise_fbh", (130, 410, 360, 28), FIELD_TEXT, "str", invert=True),
    "fbh_heizkreis_status":      FieldSpec("heizkreise_fbh", ( 80, 445, 520, 22), FIELD_TEXT, "str", invert=True),
    # Saugaustragung screen — AUTO/MAN mode is handled out of band in
    # saugaustragung_mode() via color sampling of the green selection frame
    # (both circle labels are always on-screen, so OCR alone can't distinguish).
    # Bbox retuned 2026-04-29: production was reading "US," — the leading
    # "A" was getting truncated by PSM 8 (single-word mode) on a tight bbox.
    # Wider window (420, 280, 65, 26) + PSM 7 (line mode) gives Tesseract
    # enough horizontal context to find the baseline and reads "Aus" cleanly.
    "einmalige_saugung":         FieldSpec("saugaustragung", (420, 280, 65, 26), FIELD_TEXT, "str", invert=True),
    # Automatische Saugsondenumschalteinheit screen — probe dots are handled
    # out of band in probe_dot_state() via PROBE_DOT_REGIONS.
    "sondenumschaltung_mode":    FieldSpec("automatische_saugsondenumschalteinheit", (415, 115, 155, 28), FIELD_TEXT, "str", invert=True),
    "info_leerer_sonden":        FieldSpec("automatische_saugsondenumschalteinheit", (330, 168,  55, 34), FIELD_NUM,  "int", invert=True),
}

# Fill-level bar interior (white when empty, dark when pellets present).
FILL_BAR_REGION: Optional[tuple[int, int, int, int]] = (545, 175, 15, 150)
FILL_BAR_FILLED_THRESHOLD = 200  # grayscale below this = filled pixel

# 8x8 center crop of each of the 6 probe indicator squares on the
# automatische_saugsondenumschalteinheit screen. Green=has pellets, red=empty.
# Centers were found by column-scanning the bottom strip of a known-good
# capture for saturated green/red pixels.
PROBE_DOT_REGIONS: dict[int, tuple[int, int, int, int]] = {
    1: (38, 436, 8, 8),
    2: (91, 436, 8, 8),
    3: (147, 436, 8, 8),
    4: (202, 436, 8, 8),
    5: (256, 436, 8, 8),
    6: (312, 436, 8, 8),
}

# Pixels on the bright-green selection frame around each Saugaustragung
# section. When AUTO is active the frame wraps the top (AUTO) section; when
# MAN is active it wraps the bottom (MAN) section. We sample the left edge
# of each potential frame — whichever is saturated green is the active mode.
SAUGAUSTRAGUNG_AUTO_FRAME_XY = (15, 200)
SAUGAUSTRAGUNG_MAN_FRAME_XY  = (15, 420)

# --- Info-modal graphical fingerprint (offset-tolerant) -------------------
# Solarfocus draws every info-type alert (KESSELREINIGUNG, WARTUNG-INSPEKTION,
# PELLETSMANGEL IM LAGERRAUM, ...) with the SAME blue "i" icon on a white
# dialog; only the body text changes. The icon is therefore the fingerprint —
# fingerprinting by hash never worked, because the hash box bleeds into the
# per-alert body text (incident 2026-07-31).
#
# There are (at least) TWO layout variants, and that is the point of this block:
#   * full-screen — dialog covers the display, icon top-left at (294, 34), a
#     single centred OK button at the bottom.  [WARTUNG-INSPEKTION]
#   * inset       — dialog is drawn BELOW the host screen's title bar, icon at
#     (299, 85) (+51px down, +5px right), a back-arrow button top-left inside
#     the dialog, and TWO action buttons at the bottom.
#     [PELLETSMANGEL over Saugaustragung, incident 2026-08-16]
#
# The first detector hard-coded the full-screen icon box and its white-margin
# probe points, so on the inset variant it counted 0 blue pixels against a
# required 150 and its margin probes landed on the host title bar. Not a modal
# → the modal was never dismissed → navigation tapped inert pixels for 3.5h.
#
# So: nothing here is an absolute coordinate except the search band. Locate the
# icon by SCANNING, then validate everything RELATIVE to that anchor.
INFO_MODAL_ICON_W = 43
INFO_MODAL_ICON_H = 42
# Icon search band (x0, y0, x1, y1). x is generous around screen-centre (the
# icon is centred on the dialog, the dialog is centred on the display); y spans
# the full-screen (34) and inset (85) variants plus headroom for further ones.
INFO_MODAL_SCAN_BAND = (250, 15, 400, 240)
INFO_MODAL_ICON_BLUE_MIN = 150   # candidate floor: strongly-blue px in the box
# --- Icon geometry: MEASURED, never assumed ---------------------------------
# INFO_MODAL_ICON_W/H above size the SEED SCAN WINDOW only. They must not be
# used as the icon's real extent: dialog variants draw the info disc at
# different sizes (35x36 on the WARTUNG/PELLETSMANGEL dialogs, 59x60 on
# KESSELREINIGUNG), and every geometric test that assumed a fixed 43x42 box
# broke on the larger one. On 2026-08-31 that cost ~6h of dead scraping — the
# KESSELREINIGUNG icon packed 1448 blue pixels into the 43x42 window for a fill
# of 0.8017 against a 0.80 ceiling, and the right-hand margin probe at
# ax+43+14 landed *inside* the oversized icon rather than on dialog background.
# Both failures are the same bug: a fixed box measuring a variable object.
#
# So: find the icon's actual connected blob, then measure everything relative
# to ITS edges. Nudging the 0.80 ceiling would have unblocked this one dialog
# and left the next differently-sized one to fail as `screen_unknown`.
INFO_MODAL_ICON_MIN_SIDE = 24
INFO_MODAL_ICON_MAX_SIDE = 72
# Roughly square — the disc is circular. Kills wide blue title bars (aspect
# 5.2) and the split status strips (2.1) outright.
INFO_MODAL_ICON_ASPECT = (0.75, 1.35)
# Fill of the MEASURED box. A disc leaves the corners empty (observed
# 0.405-0.670 across all three dialog variants); solid blue panels on data
# screens score 0.86-0.97. Deliberately loose: this is a sanity bound, not the
# discriminator. The white-margin and white-body checks below are what actually
# separate a dialog from a data screen, and they must stay load-bearing.
INFO_MODAL_ICON_FILL = (0.30, 0.85)
# White margins immediately left AND right of the icon at its mid-height,
# measured from the icon's MEASURED edges. A full-width blue title bar fails
# both. These probes are the primary false-positive killer.
INFO_MODAL_MARGIN_DX: tuple[int, ...] = (8, 14)
# The dialog body below the icon must be predominantly white (data screens are
# grey and busy). Coarse grid, again relative to the anchor.
INFO_MODAL_BODY_DY = (40, 170, 10)   # start, stop, step below the icon centre
INFO_MODAL_BODY_DX_STEP = 16
INFO_MODAL_BODY_WHITE_MIN = 0.80

# Consecutive alert-free cycles before `alert/active` is cleared.
#
# The heater does NOT keep re-raising a maintenance reminder once its dialog is
# acknowledged: on 2026-08-31 the KESSELREINIGUNG prompt was dismissed at
# 22:19:04Z and did not reappear in the following 17 cycles / ~2h, even though
# the boiler had NOT been cleaned. So "the dialog stopped appearing" is NOT by
# itself proof the condition cleared, and this threshold is not trying to prove
# that — the operator also receives these reminders in the Solarfocus vendor
# app, which is the authoritative channel for the physical task.
#
# What this threshold DOES buy is protection against a single missed detection
# flapping the sensor. Detection is highly reliable when a dialog is present:
# across the continuous 2026-08-31 stall the modal was detected on 74 of 74
# cycles (100%). Three consecutive misses is therefore far outside anything
# observed, while 3 cycles (~20 min) is short enough that HA tracks reality
# promptly. Condition-driven alerts that the heater DOES re-raise every cycle
# (e.g. PELLETSMANGEL, dismissed via back-arrow without acknowledging) simply
# never accumulate a streak, so `alert/active` stays on continuously for them.
ALERT_CLEAR_CONFIRM_CYCLES = 3

# --- Modal dismiss geometry ------------------------------------------------
# NEVER escape a modal by clicking an acknowledge button. The PELLETSMANGEL
# dialog's bottom-right button is "Lagerraum befüllt" — clicking it to get out
# of the way would tell the heater the pellet store had been refilled, i.e. the
# scraper would have falsified heater state to unblock itself. Preference:
#   1. the modal's own back arrow — pure navigation, mutates nothing,
#   2. a SINGLE centred OK button — acknowledge-only dialogs have no other exit
#      and the OK is the dialog's designed dismissal,
#   3. nothing. Two or more bottom buttons and no back arrow is ambiguous; we
#      refuse to guess and let the caller escalate (the stuck-screen guard in
#      navigate_to turns that into a diagnosable event rather than a stall).
INFO_MODAL_BACK_ARROW_MIN_YELLOW = 150  # yellow px making up the arrow glyph
INFO_MODAL_BACK_ARROW_NAVY_MIN = 0.25   # navy fraction of the button around it
INFO_MODAL_OK_MIN_RUN_PX = 60           # min horizontal run to count as a button
INFO_MODAL_OK_MAX_OFF_CENTRE = 80       # an OK button is centred; anything else
                                        # is an action button — do not click it

# Sanity bounds. Status_text excluded (string).
SANITY_BOUNDS: dict[str, tuple[float, float]] = {
    "kesseltemperatur":               (-10, 150),
    "restsauerstoffgehalt":           (0,    25),
    "outside_temperature":            (-30,  50),
    "fill_level_percent":             (0,   100),
    "saugzuggeblaese_h":              (0, 1_000_000),
    "lambdasonde_h":                  (0, 1_000_000),
    "waermetauscherreinigung_h":      (0, 1_000_000),
    "zuendung_h":                     (0, 1_000_000),
    "einschub_h":                     (0, 1_000_000),
    "saugaustragung_h":               (0, 1_000_000),
    "ascheaustragungsschnecke_h":     (0, 1_000_000),
    "pelletsbetrieb_teillast_h":      (0, 1_000_000),
    "pelletsbetrieb_h":               (0, 1_000_000),
    "anzahl_kesselstarts":            (0, 1_000_000),
    "betriebsstunden_seit_wartung_h": (0, 1_000_000),
    # Floor is 0 again (2026-10-26). 70a2cb3 narrowed this to (10_000, 100_000)
    # so a dropped leading digit (16_348 -> 6_348) failed BOUNDS rather than
    # reaching the delta override. It also rejected a legitimate event: the
    # heater's own counter was reset on 25.10.2026 and has counted up from zero
    # since (19 kg a day later), so a valid reading was thrown away on every
    # cycle for a day, the fuel meters stopped updating, and every cycle ran
    # its sanity retry.
    #
    # The floor is no longer needed for what it was added for: since
    # COUNTER_MAX_CONFIRMABLE_DECREASE_BUDGETS a drop of more than 40 kg is
    # rejected every cycle and never confirmable, which covers dropped digits
    # and swallowed decimals regardless of bounds. A genuine reset takes the
    # separate, date-gated path in _counter_reset_verdict. The ceiling stays:
    # an added digit (163_480) is still out of range.
    "pelletsverbrauch_kg":            (0, 100_000),
    # Lower bound 10 (not -10) keeps OCR misreads where Tesseract drops
    # the leading digit of a 2-digit value ("44" → "4") from sneaking past
    # the delta_override breaker. Buffer tanks don't run below ~10°C in
    # any reasonable operating state — anything lower is OCR error.
    "puffer_temp_top":                ( 10, 120),
    "puffer_temp_bottom":             (-10, 120),
    "og_vorlauftemperatur":           (0, 90),
    "og_vorlaufsolltemperatur":       (0, 90),
    # Bumped lower bound 0 → 20: even with the LCD/Otsu pipeline, tesseract
    # occasionally drops the trailing digit on this readout ("74" → "7"). When
    # the misread persists 3 cycles, the delta-override breaker accepts the
    # bad value as the new baseline, and the death-spiral takes ~20 min to
    # unwind once OCR drifts back. The DHW tank is never below 20 °C in normal
    # operation, so this bound rejects any "7"/"5" misread as out-of-bounds
    # (which never progresses the confirmation counter — the breaker is
    # delta-based only) and keeps the last-known-good value pinned.
    "ww_ist_temp":                    (20, 90),
    "ww_soll_temp":                   (0, 90),
    "rla_pumpe_h":                    (0, 1_000_000),
    "og_h":                           (0, 1_000_000),
    "fussbodenheizung_h":             (0, 1_000_000),
    "fbh_vorlauftemperatur":          (0, 90),
    "fbh_vorlaufsolltemperatur":      (0, 90),
    "fbh_mischerposition":            (0, 100),
    "og_mischerposition":             (0, 100),
    "info_leerer_sonden":             (0, 6),
}

# Counter fields whose values must never decrease vs. last published value.
COUNTER_FIELDS: set[str] = {
    "saugzuggeblaese_h", "lambdasonde_h", "waermetauscherreinigung_h",
    "zuendung_h", "einschub_h", "saugaustragung_h", "ascheaustragungsschnecke_h",
    "pelletsbetrieb_teillast_h", "pelletsbetrieb_h", "anzahl_kesselstarts",
    "betriebsstunden_seit_wartung_h", "pelletsverbrauch_kg",
    "rla_pumpe_h", "og_h", "fussbodenheizung_h",
}

# Scale factors a dropped decimal point can introduce on a counter readout.
# The panel renders these meters with one OR two decimals depending on the
# field ("6594.5", "557.51"), so a swallowed '.' multiplies the parsed value by
# 10 or 100 respectively. 1000 is included for headroom, not because it has
# been observed.
#
# parse_value() already repairs this class, but only for exactly-3-digit reads
# (see its comment): it has no baseline to compare against, so it cannot safely
# reinterpret a 5-digit number. Here we do have the previous value, which makes
# the test decisive — see _counter_scale_repair().
COUNTER_SCALE_FACTORS: tuple[float, ...] = (10.0, 100.0, 1000.0)

# How many decimals each counter actually SHOWS on the panel. A repair may not
# invent precision the display does not have.
#
# Learned the hard way (2026-09-24 review, 699 repairs in production): the /10
# repairs were right (5645 -> 564.5), but 512 /100 repairs were not. They
# published saugaustragung_h as 567.51 / 571.01 on a counter that displays one
# decimal, and rla_pumpe_h as 31883.2 on one that displays whole hours. Those
# raw reads were not dropped decimal points at all — most likely a stray
# trailing glyph — and dividing by 100 turned a misread into a plausible-looking
# wrong value. Being slightly too HIGH, each one then made the next correct
# read look like a decrease and get rejected.
#
# Whole-hour counters are excluded from repair entirely: with no decimal point
# on the display there is none to drop, so the premise of the repair does not
# hold, and a 10x read there is left to COUNTER_IMPLAUSIBLE_RATIO to reject.
# Screen evidence: docs/screenshots/screen-betriebsstunden-p3.png shows
# RLA-Pumpe / OG / Fussbodenheizung as whole hours; every other counter seen in
# production carries at most one decimal.
COUNTER_DISPLAY_DECIMALS: dict[str, int] = {
    "rla_pumpe_h": 0,
    "og_h": 0,
    "fussbodenheizung_h": 0,
    "anzahl_kesselstarts": 0,
    "pelletsverbrauch_kg": 0,      # "947 kg" — whole kilograms
}
COUNTER_DEFAULT_DISPLAY_DECIMALS = 1

# The decrease breaker (_DECREASE_CONFIRM) exists to unwind a baseline that was
# inflated by a misread. It must not accept an arbitrary drop just because the
# same wrong digits came back three times: the panel often does not redraw
# between cycles, so OCR sees the same pixels and three identical reads are NOT
# independent confirmation. On 2026-09-15 that is exactly how rla_pumpe_h
# 31883 -> 31834 (an 83->34 digit misread, -49 h) was accepted and served to
# Home Assistant for 17.5 h, corrupting its long-term statistics.
#
# So only a SMALL decrease is confirmable — this many per-cycle delta budgets.
# Anything larger is rejected every cycle and never counted. That is safe only
# because COUNTER_PHYSICAL_TIME_MARGIN_H below stops an upward misread from
# inflating an hour meter in the first place; without it, a large inflation
# could never be unwound.
COUNTER_MAX_CONFIRMABLE_DECREASE_BUDGETS = 2.0

# An hour meter cannot advance faster than wall-clock time. When the upward
# breaker is about to confirm an out-of-budget reading on a *_h counter, the
# advance is capped at the hours actually elapsed since the value was last
# accepted, plus this margin for whole-hour display rounding. Unlike the
# per-cycle budget this bound is exact and uncapped, so a genuine catch-up after
# an arbitrarily long outage still gets through, while a stable misread cannot.
COUNTER_PHYSICAL_TIME_MARGIN_H = 2.0

# A counter read at least this many times its own baseline is not a reading,
# it is a misparse: an hour meter reaching 5x its previous value in one cycle
# would mean tens of thousands of hours elapsed since the last scrape.
#
# This exists because SANITY_BOUNDS cannot help these fields. Their bounds are
# (0, 1_000_000) — deliberately wide, since they legitimately grow without
# limit — so the bounds layer NEVER fires for them, and the invariant that
# protects every other field ("a bounds failure never advances the delta
# confirmation counter") gives them no protection at all. That left the
# 3-cycle delta_override as the only gate, and a *stable* misread is exactly
# what it is designed to accept: OCR that repeats the same wrong glyph three
# times looks identical to a real move. Observed corrupting HA long-term
# statistics four times in 21 days (2026-08-22 .. 2026-09-03), e.g.
# einschub_h 6594.4 -> 65945.0 held ~36h.
COUNTER_IMPLAUSIBLE_RATIO = 5.0

# ...but only once the baseline is large enough that the ratio means something.
# A meter still near zero can legitimately multiply (0.1 -> 0.6 is a ratio of
# 6 and a perfectly real 0.5h of runtime), so the ratio guard stays out of the
# way below this. Above 10h, a 5x jump is physically impossible.
COUNTER_RATIO_GUARD_MIN_PREV = 10.0

# Maximum absolute change allowed between consecutive cycles per field. Catches
# OCR digit-swaps / prefix-smears that would pass a static range check (e.g.
# kesseltemperatur jumping 62 → 869 — "in range" under a 0-1000 bound, but
# physically impossible at a 5-minute interval). Fields not listed here are
# not delta-checked. Tuned for the default SCRAPE_INTERVAL_SECONDS=300.
MAX_DELTA_PER_CYCLE: dict[str, float] = {
    "kesseltemperatur":            25.0,   # °C — can ramp fast when burner ignites
    "outside_temperature":          8.0,   # °C
    "puffer_temp_top":             25.0,   # °C — top of buffer heats fast under active charging
    "puffer_temp_bottom":          40.0,   # °C — widened 2026-04-30: full boiler-ignition cycle pushes
                                            # bottom-of-tank from ~30 to ~70 in a single 5-min interval,
                                            # so the prior 20 °C cap was rejecting legitimate ramps.
                                            # Sanity-bounds (-10, 120) still catch impossible values.
    "restsauerstoffgehalt":         5.0,   # %
    # NOTE: fill_level_percent intentionally NOT delta-checked. This field
    # is the burner's internal pellet hopper, refilled in bursts by the
    # Saugaustragung suction system pulling from the main storage silo —
    # so it legitimately cycles 0 → 100% in minutes when a suction kicks
    # in. The static SANITY_BOUNDS (0, 100) are sufficient sanity; any
    # delta cap would chronically reject the normal volatility.
    "og_vorlauftemperatur":         8.0,   # °C
    "og_vorlaufsolltemperatur":    20.0,   # °C — setpoint can jump on schedule
    "og_mischerposition":          30.0,   # %  — mixer can slam open/shut
    "fbh_vorlauftemperatur":       15.0,   # widened 2026-04-30: FBH ramp during heating exceeds 8 °C
                                            # cap regularly (real swings ~10-12 °C/cycle); 15 leaves
                                            # margin without admitting impossible reads.
    "fbh_vorlaufsolltemperatur":   20.0,
    "fbh_mischerposition":         30.0,
    "ww_ist_temp":                  8.0,
    "ww_soll_temp":                50.0,   # DHW setpoint flips between day/night
    # Counter fields — monotonic check already catches decreases; delta here
    # catches unreasonably large *increases* (OCR misreads that drop digits
    # or grow them, e.g. og_h jumping 36165 → 398831 on a dropped thousands
    # separator). Budget is generous: at 5-minute intervals, hour meters
    # accrue ≤0.1 h even under pure-runtime use; 2.0 lets us catch up after
    # a short VNC outage without false rejects.
    "saugzuggeblaese_h":            2.0,
    "lambdasonde_h":                2.0,
    "waermetauscherreinigung_h":    2.0,
    "zuendung_h":                   2.0,
    "einschub_h":                   2.0,
    "saugaustragung_h":             2.0,
    "ascheaustragungsschnecke_h":   2.0,
    "pelletsbetrieb_teillast_h":    2.0,
    "pelletsbetrieb_h":             2.0,
    "betriebsstunden_seit_wartung_h": 2.0,
    "rla_pumpe_h":                  2.0,
    "og_h":                         2.0,
    "fussbodenheizung_h":           2.0,
    "anzahl_kesselstarts":         10.0,   # max ~2 starts per 5min cycle; allow headroom
    "pelletsverbrauch_kg":         20.0,   # peak burn ~2 kg/min
}

# The delta budgets above are per-CYCLE, but the gap between two readings is not
# constant. After an outage the previous value is hours old, so a perfectly
# correct reading looks like an impossible jump and gets rejected — a
# self-inflicted data gap stacked on top of the original one.
#
# Observed 2026-08-31: a 6.4h stall was followed by a 12-field rejection wave on
# resume (kesseltemperatur 38->69, outside_temperature 26->16, four run-hour
# counters, puffer_temp_top 40->71 ...), all physically correct and all held
# back for 3 cycles by the confirmation breaker. The control group is the roll
# 2h later with a ~2 minute gap: three consecutive 44-accepted / 0-rejected
# cycles, no wave.
#
# So scale the budget by how long the baseline has actually been sitting.
#
# GRACE: no widening at all until the gap exceeds this many nominal intervals.
# Normal cycles land around 390s against SCRAPE_INTERVAL_SECONDS=300, and
# scaling straight off that ratio would silently loosen every gate by ~30% in
# steady state. The gate must be UNCHANGED in normal operation and widen only
# for a real outage.
DELTA_ELAPSED_GRACE = 2.0
# CEILING: the scaling is capped, because an uncapped budget stops catching the
# OCR digit-drop / digit-insert errors this gate exists for.
#
# Sizing evidence, from the 2026-08-31 wave (7 of the 12 fields captured before
# the pod was replaced): every legitimate post-gap reading needed a scale of at
# most 1.25x, even after 6.4h — boiler and buffer temperatures saturate rather
# than climb without bound. Run-hour counters are the demanding case, since they
# can advance one hour per elapsed hour: against a 2.0h budget, a gap of up to
# ~8h fits inside 4.0x.
#
# Beyond ~8h, counters will still hit the ceiling and take the 3-cycle
# confirmation path. That is a deliberate, bounded, self-clearing delay, and it
# is the right trade against disabling transposition detection entirely.
DELTA_ELAPSED_MAX_SCALE = 4.0

# Consecutive cycles a field may OCR to None before its HA entity is marked
# unavailable.
#
# A None lands in NEITHER `accepted` nor `rejected`, so a field that stops
# reading is invisible: the cycle logs `ok`, accepted_count looks normal, and
# HA keeps serving the last retained value as though it were live. That is how
# og_vorlaufsolltemperatur sat frozen at 29.0 (a clipped bbox, fixed in the
# preceding commit) without anything noticing.
#
# Some absences are legitimate and sustained: the heater does not render the OG
# setpoint row at all in Absenkbetrieb, so the field is correctly None for as
# long as the circuit stays in setback. Publishing the last value through that
# is a lie regardless of the cause, so availability is driven by absence, not by
# whether the absence is a bug.
#
# The threshold keeps a single transient OCR miss from flapping the entity; 3
# matches DELTA_CONFIRM_THRESHOLD and ALERT_CLEAR_CONFIRM_CYCLES.
FIELD_UNAVAILABLE_AFTER_CYCLES = 3

_FIELD_NONE_STREAK: dict[str, int] = {}
_FIELD_AVAILABLE: dict[str, bool] = {}

def _field_availability_topic(field: str) -> str:
    # Second level under the field name, so the scraper's own `solarfocus/+`
    # retained-value subscription does not pick these up as sensor values.
    return f"{MQTT_TOPIC_PREFIX}/{field}/available"

def _publish_field_availability(broker: Optional[MqttBroker], dry_run: bool,
                                field: str, online: bool) -> None:
    """Flip a single field's availability, only on an actual transition."""
    if not broker or dry_run:
        return
    if _FIELD_AVAILABLE.get(field) == online:
        return
    _FIELD_AVAILABLE[field] = online
    broker.publish(_field_availability_topic(field),
                   "online" if online else "offline", retain=True)
    event(logging.INFO if online else logging.WARNING,
          "field_available" if online else "field_unavailable",
          "field readable again" if online else
          "field OCR'd to None for %d consecutive cycles — marking unavailable"
          % FIELD_UNAVAILABLE_AFTER_CYCLES,
          field=field)

# When each field's currently-published value was accepted. Used only to age the
# delta budget. In-process by design: it is empty after a restart, which yields
# scale 1.0 — identical to the pre-2026-09-01 behaviour, so a cold start is
# never worse than before, only un-improved.
_LAST_ACCEPTED_TS: dict[str, float] = {}

def _delta_allowance(field: str, max_delta: float,
                     now: Optional[float] = None) -> tuple[float, float]:
    """Return (allowed_delta, scale) for `field`, aged by elapsed time."""
    ts = _LAST_ACCEPTED_TS.get(field)
    if ts is None:
        return max_delta, 1.0
    elapsed = (time.time() if now is None else now) - ts
    if elapsed <= DELTA_ELAPSED_GRACE * SCRAPE_INTERVAL_SECONDS:
        return max_delta, 1.0
    scale = min(DELTA_ELAPSED_MAX_SCALE, elapsed / SCRAPE_INTERVAL_SECONDS)
    scale = max(1.0, scale)
    return max_delta * scale, scale

# Counters the heater itself can RESET, and the field holding the date of that
# reset. A reset is a real event, not a misread — the heater's fuel counter went
# 16_6xx -> 0 on 25.10.2026 — and without a path for it the monotonicity and
# bounded-decrease guards would reject the new, correct value forever.
#
# The panel prints the reset date beside the value, which is what makes this
# safe to automate: a misread cannot change the date. A reset is accepted only
# when ALL of these hold, for DELTA_CONFIRM_THRESHOLD consecutive cycles:
#   * the value dropped, and is small enough to be a fresh counter;
#   * the date parses, is not in the future, and is NEWER than the last one we
#     published — or, if we have none yet (first deploy), is within
#     COUNTER_RESET_RECENT_DAYS, so an old date next to a misread value cannot
#     qualify;
#   * the value is the same figure counting up, not jumping around.
# While it is pending, the date is held back with the value, so a restart in
# the middle of the episode simply starts the confirmation again.
COUNTER_SINCE_FIELDS: dict[str, str] = {"pelletsverbrauch_kg": "pelletsverbrauch_seit"}
COUNTER_RESET_MAX_VALUE: dict[str, float] = {"pelletsverbrauch_kg": 2_000.0}
COUNTER_RESET_MAX_STEP: dict[str, float] = {"pelletsverbrauch_kg": 40.0}
COUNTER_RESET_RECENT_DAYS = 14
_RESET_CONFIRM: dict[str, tuple[str, float, int]] = {}

_DMY_RE = re.compile(r"(\d{2})\.(\d{2})\.(\d{4})")


def _parse_dmy(raw: object) -> Optional[datetime]:
    """dd.mm.yyyy -> datetime, or None. Strict: a garbled date must not qualify."""
    if not isinstance(raw, str):
        return None
    mt = _DMY_RE.fullmatch(raw.strip())
    if not mt:
        return None
    try:
        return datetime(int(mt.group(3)), int(mt.group(2)), int(mt.group(1)))
    except ValueError:
        return None


def _normalise_date_text(raw: object) -> Optional[str]:
    """Pull a clean dd.mm.yyyy out of OCR text, or None."""
    if not isinstance(raw, str):
        return None
    mt = _DMY_RE.search(raw.replace(",", ".").replace(" ", ""))
    if not mt:
        return None
    text = mt.group(0)
    return text if _parse_dmy(text) else None


def _counter_reset_verdict(field: str, val: float, prev: float,
                           values: dict[str, object], broker: Any,
                           count_it: bool) -> Optional[str]:
    """None: not a reset candidate (use the normal decrease handling).
    "pending": looks like a reset, not yet confirmed — hold value AND date.
    "accept": confirmed reset — publish both and re-baseline."""
    since_field = COUNTER_SINCE_FIELDS.get(field)
    if since_field is None or val >= prev:
        return None
    if val > COUNTER_RESET_MAX_VALUE.get(field, 0.0):
        return None
    new_text = values.get(since_field)
    new_date = _parse_dmy(new_text)
    if new_date is None:
        return None
    now = datetime.now()
    if new_date.date() > now.date():
        return None
    old_date = _parse_dmy(broker.get_last(since_field)) if broker else None
    if old_date is not None:
        if new_date <= old_date:
            return None
    elif (now - new_date).days > COUNTER_RESET_RECENT_DAYS:
        return None

    if not count_it:
        return "pending"
    tracked = _RESET_CONFIRM.get(field)
    step_ok = (tracked is not None and tracked[0] == new_text
               and -0.5 <= val - tracked[1] <= COUNTER_RESET_MAX_STEP.get(field, 0.0))
    count = tracked[2] + 1 if step_ok else 1
    if count >= DELTA_CONFIRM_THRESHOLD:
        _RESET_CONFIRM.pop(field, None)
        event(logging.WARNING, "counter_reset_accepted",
              "heater counter reset confirmed by a new reset date — re-baselining",
              field=field, value=val, prev=prev, since=new_text,
              confirmations=count)
        return "accept"
    _RESET_CONFIRM[field] = (str(new_text), val, count)
    return "pending"


def _counter_scale_repair(field: str, val: float, prev: float) -> Optional[float]:
    """Return `val` with its dropped decimal point restored, or None if `val`
    is not a dropped-decimal misread of a plausible reading.

    The test is deliberately narrow, and its narrowness is what makes it safe
    to repair rather than merely reject: we only rewrite `val` when dividing it
    by a power of ten lands within the field's NORMAL per-cycle delta budget of
    the previous value, and does not move the counter backwards. In other
    words, we accept the repair only when inserting a decimal point turns an
    impossible reading into an unremarkable one.

    Repairs as observed in production:

        saugaustragung_h  557.81 ->  5586.0  ->  558.6   (/10,  +0.79)
        einschub_h       6594.4  -> 65945.0  -> 6594.5   (/10,  +0.10)
        einschub_h       6597.4  -> 65975.0  -> 6597.5   (/10,  +0.10)

    Deliberately NOT repaired (see COUNTER_DISPLAY_DECIMALS):

        saugaustragung_h  557.4  -> 55751.0  -/-> 557.51  two decimals on a
            one-decimal display; almost certainly a trailing glyph, not a
            dropped point. The original version of this docstring listed it as
            a verified /100 repair — it was the first instance of the bug.

    Returns None for in-budget values (nothing to repair), for non-integral
    reads (a dropped '.' always yields an integer), and for anything whose
    rescaling does not land cleanly — those fall through to the ordinary delta
    gate, where COUNTER_IMPLAUSIBLE_RATIO stops them being confirmed.
    """
    base = MAX_DELTA_PER_CYCLE.get(field)
    if base is None or prev <= 0 or val <= prev:
        return None
    decimals = COUNTER_DISPLAY_DECIMALS.get(field, COUNTER_DEFAULT_DISPLAY_DECIMALS)
    if decimals == 0:
        # No decimal point on the display, so none can have been swallowed.
        return None
    # A swallowed decimal point always produces a whole number.
    if val != int(val):
        return None
    allowed, _ = _delta_allowance(field, base)
    if abs(val - prev) <= allowed:
        return None                      # plausible as-is; not our business

    def _ok(candidate: float) -> bool:
        # Monotonic (never invent a decrease), within the normal budget, and no
        # finer than the display can show — 557.51 is not a reading a
        # one-decimal panel can produce.
        return (candidate >= prev and candidate - prev <= allowed
                and round(candidate, decimals) == round(candidate, 6))

    candidates: set[float] = set()
    # (a) The decimal point was simply swallowed: 65945 -> 6594.5.
    for scale in COUNTER_SCALE_FACTORS:
        if _ok(val / scale):
            candidates.add(round(val / scale, decimals))
    # (b) The decimal point was lost AND a trailing "1" was appended.
    #
    # Established from the raws, not guessed. Of the two models that fit the
    # live capture (panel "571.1 h" -> OCR 57111, 5 of 5 reads), only this one
    # also fits every historical read the old /100 path mis-repaired:
    #
    #     raw     prev    trailing "1"   point read as "1"
    #     55751   557.4   557.5          557.1  (decrease - impossible)
    #     56751   567.4   567.5          567.1  (decrease - impossible)
    #     57101   571.0   571.0          570.1  (decrease - impossible)
    #     57111   571.0   571.1          571.1
    #
    # which is also exactly why /100 was always 0.01 high: it kept the stray
    # glyph as a second decimal. Kept deliberately narrow — an earlier
    # version deleted ANY single digit and found two plausible readings for
    # most values, which would have frozen the counter just the same.
    digits = str(int(val))
    if len(digits) >= 3 and digits.endswith("1"):
        candidate = int(digits[:-1]) / (10 ** decimals)
        if _ok(candidate):
            candidates.add(round(candidate, decimals))

    # The two shapes cannot both fit — (a) lands near 10x the true value — so
    # more than one candidate means something else is going on. Refuse rather
    # than pick.
    if len(candidates) == 1:
        return candidates.pop()
    return None

# Deadlock-breaker for legitimate large changes. If a field reads the same (≈)
# out-of-delta value across N consecutive cycles, accept it — OCR misreads
# don't repeat pixel-identically, so persistent agreement implies the physical
# value genuinely moved. At SCRAPE_INTERVAL_SECONDS=300, N=3 = ~15 min of
# confirmation before overriding. Tracker is in-memory (resets on pod restart,
# which is fine: the retained MQTT value is then refreshed on first cycle).
_DELTA_CONFIRM: dict[str, tuple[float, int]] = {}
DELTA_CONFIRM_THRESHOLD = 3

# Same idea but for the counter monotonicity guard. Without this breaker, a
# single OCR-inflated read that gets retained as the new baseline pins the
# counter forever — every subsequent (correct, lower) read trips "decreased
# from", with no path back. With this, three consecutive same-ish lower reads
# override the inflated baseline. Tolerance is generous because hour counters
# tick by ≤0.1/cycle so consecutive correct reads agree to within ~1.
_DECREASE_CONFIRM: dict[str, tuple[float, int]] = {}
DECREASE_CONFIRM_TOLERANCE = 1.0

# Home Assistant discovery metadata per field.
@dataclass
class SensorMeta:
    name: str  # human-readable
    unit: Optional[str] = None
    device_class: Optional[str] = None
    state_class: Optional[str] = None

SENSORS: dict[str, SensorMeta] = {
    # main screen
    "kesseltemperatur":     SensorMeta("Kesseltemperatur", "°C", "temperature", "measurement"),
    "restsauerstoffgehalt": SensorMeta("Restsauerstoffgehalt", "%", None, "measurement"),
    "status_text":          SensorMeta("Status"),
    # The red header banner. Distinct from "Status" (the blue strip, which just
    # reads "Alarm aktiv!") because this one names WHICH fault, e.g.
    # "14 max. Saug - Laufzeit erreicht".
    "alarm_banner":         SensorMeta("Alarm"),
    # "Brenner Füllstand" (was "Pellets Füllstand") — this is the burner's
    # internal hopper that the Saugaustragung suction system tops up; not the
    # silo level. The new name disambiguates it from the storage tank.
    "fill_level_percent":   SensorMeta("Brenner Füllstand", "%", None, "measurement"),
    "outside_temperature":  SensorMeta("Außentemperatur", "°C", "temperature", "measurement"),
    # Betriebsstundenzähler page 1
    "saugzuggeblaese_h":             SensorMeta("Saugzuggebläse", "h", "duration", "total_increasing"),
    "lambdasonde_h":                 SensorMeta("Lambdasonde", "h", "duration", "total_increasing"),
    "waermetauscherreinigung_h":     SensorMeta("Wärmetauscherreinigung", "h", "duration", "total_increasing"),
    "zuendung_h":                    SensorMeta("Zündung", "h", "duration", "total_increasing"),
    "einschub_h":                    SensorMeta("Einschub", "h", "duration", "total_increasing"),
    "saugaustragung_h":              SensorMeta("Saugaustragung", "h", "duration", "total_increasing"),
    "ascheaustragungsschnecke_h":    SensorMeta("Ascheaustragungsschnecke", "h", "duration", "total_increasing"),
    # Betriebsstundenzähler page 2
    "pelletsbetrieb_teillast_h":     SensorMeta("Pelletsbetrieb Teillast", "h", "duration", "total_increasing"),
    "pelletsbetrieb_h":              SensorMeta("Pelletsbetrieb", "h", "duration", "total_increasing"),
    "anzahl_kesselstarts":           SensorMeta("Kesselstarts", None, None, "total_increasing"),
    "betriebsstunden_seit_wartung_h": SensorMeta("Betriebsstunden seit Wartung", "h", "duration", "total_increasing"),
    "pelletsverbrauch_kg":           SensorMeta("Pelletsverbrauch", "kg", "weight", "total_increasing"),
    "pelletsverbrauch_seit":         SensorMeta("Pelletsverbrauch seit"),
    # Kessel screen
    "puffer_temp_top":               SensorMeta("Puffer oben", "°C", "temperature", "measurement"),
    "puffer_temp_bottom":            SensorMeta("Puffer unten", "°C", "temperature", "measurement"),
    "kessel_status_text":            SensorMeta("Kessel Status"),
    # Heizkreis OG
    "og_vorlauftemperatur":          SensorMeta("OG Vorlauf Ist", "°C", "temperature", "measurement"),
    "og_vorlaufsolltemperatur":      SensorMeta("OG Vorlauf Soll", "°C", "temperature", "measurement"),
    "og_mischerposition":            SensorMeta("OG Mischerposition", "%", None, "measurement"),
    "og_status_text":                SensorMeta("OG Status"),
    "og_heizkreis_status":           SensorMeta("OG Heizkreis"),
    # Warmwasser (Trinkwasserspeicher)
    "ww_ist_temp":                   SensorMeta("Warmwasser Ist", "°C", "temperature", "measurement"),
    "ww_soll_temp":                  SensorMeta("Warmwasser Soll", "°C", "temperature", "measurement"),
    "ww_modus":                      SensorMeta("Warmwasser Modus"),
    # Betriebsstundenzähler page 3 (Wärmeverteilung)
    "rla_pumpe_h":                   SensorMeta("RLA-Pumpe", "h", "duration", "total_increasing"),
    "og_h":                          SensorMeta("OG Heizkreis", "h", "duration", "total_increasing"),
    "fussbodenheizung_h":            SensorMeta("Fussbodenheizung", "h", "duration", "total_increasing"),
    # Heizkreis Fussbodenheizung (live)
    "fbh_vorlauftemperatur":         SensorMeta("FBH Vorlauf Ist", "°C", "temperature", "measurement"),
    "fbh_vorlaufsolltemperatur":     SensorMeta("FBH Vorlauf Soll", "°C", "temperature", "measurement"),
    "fbh_mischerposition":           SensorMeta("FBH Mischerposition", "%", None, "measurement"),
    "fbh_status_text":               SensorMeta("FBH Status"),
    "fbh_heizkreis_status":          SensorMeta("FBH Heizkreis"),
    # Saugaustragung / probe-switching configuration (probe dots are
    # binary_sensors, registered separately in publish_discovery)
    "saugaustragung_mode":           SensorMeta("Saugaustragung Modus"),
    "einmalige_saugung":             SensorMeta("Einmalige Saugung"),
    "sondenumschaltung_mode":        SensorMeta("Sondenumschaltung"),
    "info_leerer_sonden":            SensorMeta("Info-Schwelle leerer Sonden"),
}

# =============================================================================
# Config
# =============================================================================

load_dotenv()

def env(name: str, default: Optional[str] = None, required: bool = False) -> str:
    val = os.environ.get(name, default)
    if required and val is None:
        sys.exit(f"missing required env var: {name}")
    return val  # type: ignore[return-value]

VNC_HOST = env("VNC_HOST", "")
VNC_PORT = int(env("VNC_PORT", "5900"))
VNC_PASSWORD = env("VNC_PASSWORD", "")
MQTT_HOST = env("MQTT_HOST", "localhost")
MQTT_PORT = int(env("MQTT_PORT", "1883"))
MQTT_TOPIC_PREFIX = env("MQTT_TOPIC_PREFIX", "solarfocus")
# Bulky diagnostic payloads live on a SIBLING tree, not under MQTT_TOPIC_PREFIX.
#
# scraper/last_error_image is a retained base64 PNG of the framebuffer we got
# stuck on. Retention is deliberate and worth keeping: it is what lets the HA
# `image.` entity still show the last stuck frame after a restart, and it is how
# the KESSELREINIGUNG dialog was recovered on 2026-08-31 without touching VNC.
#
# The cost is that it dominates any wildcard dump of the sensor tree. Measured
# 2026-09-01: the retained payload is 17,189 bytes, and a `solarfocus/#` dump is
# 19,224 bytes with it versus 1,999 bytes without — 89% of the dump is this one
# topic. Moving it to `solarfocus-diag/` keeps the diagnostic (and its
# retention) while making `solarfocus/#` readable again.
MQTT_DIAG_TOPIC_PREFIX = env("MQTT_DIAG_TOPIC_PREFIX", f"{MQTT_TOPIC_PREFIX}-diag")
MQTT_DISCOVERY_PREFIX = env("MQTT_DISCOVERY_PREFIX", "homeassistant")
MQTT_DEVICE_ID = env("MQTT_DEVICE_ID", "solarfocus_pellettop")
# Initial-connect + auto-reconnect backoff. The broker (Mosquitto) is briefly
# unreachable during node reboots / mosquitto restarts; a bare connect() there
# raises ConnectionRefusedError, the process exits 1, and k8s CrashLoopBackOffs
# it (pages CRITICAL for a transient blip). Instead we retry the initial connect
# with exponential backoff (capped) and let paho's loop thread auto-reconnect
# mid-run with the same cap — the scraper waits for the broker instead of dying.
MQTT_CONNECT_BACKOFF_INITIAL_SECONDS = float(env("MQTT_CONNECT_BACKOFF_INITIAL_SECONDS", "1"))
MQTT_CONNECT_BACKOFF_MAX_SECONDS = float(env("MQTT_CONNECT_BACKOFF_MAX_SECONDS", "60"))
SCRAPE_INTERVAL_SECONDS = int(env("SCRAPE_INTERVAL_SECONDS", "300"))
VNC_CONNECT_TIMEOUT_SECONDS = int(env("VNC_CONNECT_TIMEOUT_SECONDS", "10"))
CLICK_DELAY_SECONDS = float(env("CLICK_DELAY_SECONDS", "1.5"))
# navigate_to gives up after this many consecutive captures showing the SAME
# identified screen (i.e. this many minus one ineffective clicks). 4 leaves
# room for one slow redraw while still aborting well inside max_steps.
NAV_STUCK_THRESHOLD = int(env("NAV_STUCK_THRESHOLD", "4"))
# Tesseract is invoked directly (stdin -> stdout), not through pytesseract —
# see _tesseract() for why. TESSERACT_CMD matches pytesseract's own env knob
# name so an operator can point at a non-PATH binary the same way.
TESSERACT_CMD = env("TESSERACT_CMD", "tesseract")
OCR_TIMEOUT_SECONDS = float(env("OCR_TIMEOUT_SECONDS", "30"))
METRICS_PORT = int(env("METRICS_PORT", "8080"))
LOG_LEVEL = env("LOG_LEVEL", "INFO")

SCREENSHOT_DIR = Path(__file__).parent / "screenshots"
# In the cluster the image's rootfs is mounted READ-ONLY, so SCREENSHOT_DIR is
# not writable and `main.py click` died on its mkdir — the click had already
# landed, but the diagnostic screenshot was lost and the command looked like it
# had failed. Fall back to a writable temp dir instead of dropping the evidence.
SCREENSHOT_FALLBACK_DIR = Path(tempfile.gettempdir()) / "solarfocus-screenshots"


def screenshot_path(name: str) -> Path:
    """Return `name` inside the first writable screenshot directory."""
    for base in (SCREENSHOT_DIR, SCREENSHOT_FALLBACK_DIR):
        try:
            base.mkdir(parents=True, exist_ok=True)
            probe = base / ".write-test"
            probe.touch()
            probe.unlink()
            return base / name
        except OSError:
            continue
    return Path(tempfile.gettempdir()) / name

# =============================================================================
# Logging
# =============================================================================

class _JsonFormatter(jsonlogger.JsonFormatter):
    def add_fields(self, log_record, record, message_dict):
        super().add_fields(log_record, record, message_dict)
        log_record["timestamp"] = datetime.now(timezone.utc).isoformat()
        log_record["level"] = record.levelname
        log_record.setdefault("event_type", "log")

def _setup_logging() -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter("%(message)s"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(LOG_LEVEL)
    # vncdotool/twisted are noisy
    logging.getLogger("twisted").setLevel(logging.WARNING)
    logging.getLogger("vncdotool").setLevel(logging.WARNING)
    return logging.getLogger("solarfocus")

log = _setup_logging()

def event(level: int, event_type: str, message: str, **fields) -> None:
    log.log(level, message, extra={"event_type": event_type, **fields})

# =============================================================================
# Metrics
# =============================================================================

m_up = Gauge("solarfocus_scraper_up", "Process is running")
m_last_run = Gauge("solarfocus_scraper_last_run_timestamp_seconds", "Unix time of last completed cycle")
m_last_dur = Gauge("solarfocus_scraper_last_run_duration_seconds", "Duration of last cycle in seconds")
m_runs = Counter("solarfocus_scraper_runs_total", "Cycles by status", ["status"])

# Screen-identification resilience metrics. Before these, an unknown-screen
# incident manifested as a generic "navigation_failed" run status with no hint
# of why — hash-match failure vs. unknown sub-screen vs. genuinely-offline heater
# all looked identical. Splitting them lets alerts target the actual cause.
m_screen_ident = Counter(
    "solarfocus_scraper_screen_identified_total",
    "Screens identified by the recognizer, split by detection method",
    ["screen", "via"],  # via: "hash" | "ocr" | "icon"
)
m_field_missing = Counter(
    "solarfocus_scraper_field_missing_total",
    "Cycles in which a field OCR'd to None (present in neither accepted nor rejected)",
    ["field"],
)
m_screen_hash_adopted = Counter(
    "solarfocus_scraper_screen_hash_adopted_total",
    "OCR-confirmed hash_region fingerprints adopted at runtime for a screen",
    ["screen"],
)
m_screen_unknown = Counter(
    "solarfocus_scraper_screen_unknown_total",
    "Captures where no known screen matched (neither hash nor OCR)",
)
m_nav_escape = Counter(
    "solarfocus_scraper_nav_escape_total",
    "navigate_to triggered escape-hatch after 3 consecutive unknown screens",
)
m_nav_abort = Counter(
    "solarfocus_scraper_nav_abort_total",
    "navigate_to aborted after 5 consecutive unknown screens",
)
# Distinct from nav_abort on purpose. "Unknown screen" and "known screen that
# will not change when clicked" are different failures with different fixes,
# and the 2026-08-16 stall was the second one wearing the first one's clothes:
# the walker identified the screen confidently and clicked inert pixels 12
# times, so it logged navigate_max_steps and nothing pointed at the cause.
m_nav_stuck = Counter(
    "solarfocus_scraper_nav_stuck_total",
    "navigate_to aborted because the identified screen did not change across "
    "consecutive clicks (taps landing on inert pixels)",
    ["screen"],
)

# =============================================================================
# VNC helpers
# =============================================================================

def _vnc_target() -> str:
    # vncdotool accepts "host::port" (double colon = explicit TCP port).
    return f"{VNC_HOST}::{VNC_PORT}"

def vnc_connect():
    """Connect with timeout. Returns the client or raises."""
    target = _vnc_target()
    event(logging.INFO, "vnc_connecting", "connecting to VNC", target=target)
    # vnc_api.connect blocks on connect; wrap with a watchdog timer if needed.
    # For now rely on TCP connect timeout being reasonable.
    client = vnc_api.connect(target, password=VNC_PASSWORD or None, timeout=VNC_CONNECT_TIMEOUT_SECONDS)
    event(logging.INFO, "vnc_connected", "VNC connected")
    return client

def vnc_capture(client, save_path: Optional[Path] = None) -> Image.Image:
    """Refresh framebuffer and return PIL Image. Optionally save PNG."""
    client.refreshScreen()
    img = client.screen.copy() if client.screen else None
    if img is None:
        raise RuntimeError("vnc client returned no screen")
    if save_path:
        try:
            save_path.parent.mkdir(parents=True, exist_ok=True)
            img.save(save_path)
        except OSError as e:
            # A screenshot is a diagnostic nicety; never fail a capture that
            # already succeeded because the filesystem is read-only.
            event(logging.WARNING, "screenshot_save_failed",
                  "could not write screenshot", path=str(save_path), error=str(e))
    return img

def vnc_click(client, x: int, y: int) -> None:
    client.mouseMove(x, y)
    time.sleep(0.1)
    client.mousePress(1)

# =============================================================================
# Image / OCR helpers
# =============================================================================

def crop(img: Image.Image, region: tuple[int, int, int, int]) -> Image.Image:
    x, y, w, h = region
    return img.crop((x, y, x + w, y + h))

def region_hash(img: Image.Image, region: tuple[int, int, int, int]) -> str:
    return hashlib.sha256(crop(img, region).tobytes()).hexdigest()

def _otsu_threshold(gray: Image.Image) -> int:
    """Otsu's automatic threshold for grayscale image. Pure-PIL, no numpy.
    Returns the gray level (0-255) that best separates foreground/background
    by maximising between-class variance. Used by the LCD pipeline to adapt
    to lighting/anti-aliasing variation that fixed thresholds can't handle."""
    hist = gray.histogram()
    total = sum(hist)
    sum_total = sum(i * h for i, h in enumerate(hist))
    sum_b = 0.0
    w_b = 0
    max_var = 0.0
    thresh = 0
    for i in range(256):
        w_b += hist[i]
        if w_b == 0:
            continue
        w_f = total - w_b
        if w_f == 0:
            break
        sum_b += i * hist[i]
        m_b = sum_b / w_b
        m_f = (sum_total - sum_b) / w_f
        var = w_b * w_f * (m_b - m_f) ** 2
        if var > max_var:
            max_var = var
            thresh = i
    return thresh

def _tesseract(img: Image.Image, lang: str, config: str) -> str:
    """OCR `img` by piping PNG bytes to tesseract's stdin and reading stdout.

    Deliberately NOT pytesseract.image_to_string. That helper round-trips every
    single call through THREE temp files: `NamedTemporaryFile(prefix='tess_')`
    creates `tess_XXXX`, it then writes `tess_XXXX_input.png` beside it, and
    tesseract writes `tess_XXXX.txt` — all three created and unlinked again
    within the call (pytesseract.save/cleanup).

    That churn is what made the pod look like it was leaking memory. At ~60-70
    OCR calls per cycle and ~185 cycles/day that is ~36k file create+unlink
    pairs a day, and the kernel charges the resulting dentry+inode slab to the
    container's memory cgroup. cAdvisor's working set is
    `memory.current - inactive_file`, which *includes* `slab_reclaimable`, so
    `container_memory_working_set_bytes` climbed ~10 MiB/day (231 MiB of a
    256 MiB limit after 12 days) while the Python heap itself was flat:
    measured on 2026-08-30, cgroup `anon` 96.9 MiB / `file` 11.5 MiB /
    `slab_reclaimable` 132.8 MiB, `process_open_fds` 12 and flat,
    `container_memory_rss` trending *down* 2.7 MiB/day. Slab is reclaimable, so
    this was never going to OOM-kill — but it pins the pod at ~100% of its
    limit and keeps ContainerMemoryNearLimit firing forever.

    Piping through stdin/stdout creates no files at all, so there is no dentry
    churn to cache. Output is byte-identical to pytesseract's temp-file path:
    pytesseract.prepare() saves in-memory images as PNG unchanged, and reading
    tesseract's `.txt` output file yields the same bytes tesseract writes to
    stdout. tests/test_ocr_no_tempfiles.py pins both properties.
    """
    buf = BytesIO()
    img.save(buf, format="PNG")
    # `-` for imagename and outputbase = stdin/stdout. `-c` variables must come
    # after the positional args, which shlex.split of our config strings gives.
    argv = [TESSERACT_CMD, "-", "-", "-l", lang, *shlex.split(config)]
    try:
        proc = subprocess.run(
            argv,
            input=buf.getvalue(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=OCR_TIMEOUT_SECONDS,
        )
    except FileNotFoundError as e:
        raise RuntimeError(f"{TESSERACT_CMD} not found on PATH") from e
    if proc.returncode != 0:
        raise RuntimeError(
            f"tesseract exited {proc.returncode}: "
            f"{proc.stderr.decode('utf-8', 'replace').strip()[:200]}")
    return proc.stdout.decode("utf-8", "replace")


def ocr(img: Image.Image, region: tuple[int, int, int, int], config: str,
        lang: str = "deu", invert: bool = False, lcd: bool = False) -> str:
    from PIL import ImageOps
    c = crop(img, region)
    if invert:
        # Grayscale-then-invert handles white-on-blue (status bars) much better
        # than RGB invert, which produces low-contrast yellow-on-yellow.
        c = ImageOps.invert(c.convert("L"))
    if lcd:
        # LCD pipeline: 3x LANCZOS upscale + Otsu binarize. The straight 2x
        # grayscale path occasionally drops the trailing digit on this LCD-
        # style font (e.g. "74" → "7") — once that misread persists 3 cycles,
        # the delta-override breaker accepts the bad value as the new baseline.
        # Otsu binarisation gives tesseract pure black-and-white pixels with
        # no anti-aliasing greys, which is what its LSTM was actually trained
        # on. Validated on the warmwasser tank readout.
        gray = c.convert("L")
        big = gray.resize((gray.width * 3, gray.height * 3), Image.LANCZOS)
        t = _otsu_threshold(big)
        big = big.point(lambda p: 0 if p < t else 255, mode="L")
    else:
        big = c.resize((c.width * 2, c.height * 2), Image.LANCZOS)
    return _tesseract(big, lang=lang, config=config).strip()

def parse_value(raw: str, kind: str, whole: bool = False) -> Optional[float | int | str]:
    """`whole`: the panel prints this field without a decimal point, so a
    3-digit read is a 3-digit number, not a swallowed "NN.N"."""
    if kind == "str":
        return raw or None
    cleaned = raw.replace(",", ".").replace(" ", "").replace("°C", "").replace("%", "").strip()
    if not cleaned:
        return None
    try:
        if kind == "int":
            return int(cleaned)
        val = float(cleaned)
        # Dropped-decimal heuristic: Tesseract occasionally eats the '.' on
        # small fonts ("35.7" → "357", "46.9" → "469"). If we got exactly
        # 3 digits, no dot, and the result is > 200, reinterpret as "NN.N".
        # 200 was chosen as a safe threshold: real percentages top out at 100,
        # temperatures top out near 150 °C even under peak burner load, and
        # no field this scraper reads legitimately exceeds 200 as a small int.
        # Not for whole-number fields: the fuel counter prints "947 kg", and
        # reading that as 94.7 froze the HA counter at 200 for a month.
        if (not whole and "." not in cleaned and cleaned.isdigit()
                and len(cleaned) == 3 and val > 200):
            return float(f"{cleaned[:-1]}.{cleaned[-1]}")
        return val
    except ValueError:
        return None

def alarm_banner_text(img: Image.Image) -> Optional[str]:
    """Return the text of the red header alarm banner, or None when no alarm
    is being displayed.

    Presence is decided by COLOUR, not by whether OCR produced something: the
    same strip is grey header chrome when the heater is healthy, and tesseract
    will happily hallucinate a few characters out of chrome and antialiasing.
    Gating on red keeps "no alarm" a hard, unambiguous answer.

    The text is white-on-red, so it needs the same inversion as the blue status
    line. The return value mirrors what the panel shows — "14 max. Saug -
    Laufzeit erreicht" — with the code omitted if only the text reads, and vice
    versa, so a partial OCR still surfaces something actionable rather than
    nothing.
    """
    band = crop(img, ALARM_BANNER_BBOX).convert("RGB")
    px = list(band.get_flattened_data())
    if not px:
        return None
    red = sum(1 for p in px if _px_banner_red(p))
    if red / len(px) < ALARM_BANNER_RED_FRACTION:
        return None
    code = ocr(img, ALARM_BANNER_CODE_BBOX, FIELD_NUM, invert=True).strip()
    text = ocr(img, ALARM_BANNER_TEXT_BBOX, FIELD_TEXT, invert=True).strip()
    parts = [p for p in (code, text) if p]
    if not parts:
        # Red band with no readable content: still an alarm, and saying so is
        # better than reporting "no alarm" because OCR had a bad frame.
        return "Alarm (unreadable)"
    return " ".join(parts)

def fill_level_percent(img: Image.Image) -> Optional[float]:
    if FILL_BAR_REGION is None or any(v is None for v in FILL_BAR_REGION):
        return None
    bar = crop(img, FILL_BAR_REGION).convert("L")
    pixels = list(bar.get_flattened_data())
    if not pixels:
        return None
    filled = sum(1 for p in pixels if p < FILL_BAR_FILLED_THRESHOLD)
    return round(100.0 * filled / len(pixels), 1)

def probe_dot_state(img: Image.Image, region: tuple[int, int, int, int]) -> Optional[bool]:
    """True if dot is predominantly green (probe has pellets), False if red
    (probe empty), None if neither channel clearly dominates — most likely a
    miscalibrated bbox pointing at grey chrome. The 1.2x margin rejects
    anti-aliased edges and grey borders without rejecting legitimate saturated
    dots."""
    rgb = crop(img, region).convert("RGB")
    px = list(rgb.get_flattened_data())
    r_sum = sum(p[0] for p in px)
    g_sum = sum(p[1] for p in px)
    if g_sum > r_sum * 1.2:
        return True
    if r_sum > g_sum * 1.2:
        return False
    return None

def saugaustragung_mode(img: Image.Image) -> Optional[str]:
    """Detect whether AUTO or MAN is the currently-selected mode on the
    Saugaustragung screen. Both labelled circles are always visible, so OCR
    can't tell which is active — but the UI draws a bright-green rectangle
    around the selected section, so a single pixel sample on each frame's
    left edge is enough to classify."""
    rgb = img.convert("RGB")
    def is_green(xy: tuple[int, int]) -> bool:
        r, g, b = rgb.getpixel(xy)
        return g > 150 and g > r + 60 and g > b + 60
    if is_green(SAUGAUSTRAGUNG_AUTO_FRAME_XY):
        return "AUTO"
    if is_green(SAUGAUSTRAGUNG_MAN_FRAME_XY):
        return "MAN"
    return None

@dataclass(frozen=True)
class InfoModal:
    """A detected info-modal and how to get out of it.

    `icon_box` is where the blue "i" icon was actually found (x, y, w, h) —
    layout variants put it at different offsets, so this is the anchor every
    other measurement is relative to. `dismiss_xy` is a tap that leaves the
    dialog WITHOUT changing heater state, or None when the dialog offers no
    unambiguous one (see the INFO_MODAL_* dismiss-geometry comment)."""
    icon_box: tuple[int, int, int, int]
    dismiss_xy: Optional[tuple[int, int]] = None
    dismiss_via: Optional[str] = None   # "back_arrow" | "ok_button"


def _px_white(p) -> bool:
    r, g, b = p[:3]
    return r > 200 and g > 200 and b > 200

def _px_icon_blue(p) -> bool:
    """The saturated blue of the info "i" disc."""
    r, g, b = p[:3]
    return b > 120 and b - r > 60 and b - g > 40

def _px_navy(p) -> bool:
    """Dark navy of the modal's back-arrow button — deliberately distinct from
    the bright blue of the action buttons (`_px_button_blue`)."""
    r, g, b = p[:3]
    return b > 45 and r < 110 and g < 125 and b - r > 25 and b >= g

def _px_banner_red(p) -> bool:
    """Saturated red of the header alarm band."""
    r, g, b = p[:3]
    return r > 150 and r - g > 80 and r - b > 80


def _px_button_blue(p) -> bool:
    """Bright blue of a Solarfocus push-button face."""
    r, g, b = p[:3]
    return b > 150 and b - r > 70 and b > g

def _px_arrow_yellow(p) -> bool:
    """Yellow/amber of the back-arrow glyph."""
    r, g, b = p[:3]
    return r > 150 and g > 110 and b < 110 and r - b > 70


def _info_modal_icon_candidates(px, max_candidates: int = 12) -> list[tuple[int, int, int]]:
    """Scan INFO_MODAL_SCAN_BAND for icon-sized windows holding at least
    INFO_MODAL_ICON_BLUE_MIN strongly-blue pixels.

    Returns (blue_count, x, y) sorted strongest-first, with overlapping windows
    suppressed so each entry is a distinct blob rather than 40 shifted views of
    the same one. A 2-D prefix sum makes every window an O(1) lookup, which is
    what keeps this affordable in pure Python on every capture."""
    bx0, by0, bx1, by1 = INFO_MODAL_SCAN_BAND
    w, h = bx1 - bx0, by1 - by0
    iw, ih = INFO_MODAL_ICON_W, INFO_MODAL_ICON_H
    if w < iw or h < ih:
        return []
    ps = [[0] * (w + 1) for _ in range(h + 1)]
    for j in range(h):
        prev, cur, run = ps[j], ps[j + 1], 0
        y = by0 + j
        for i in range(w):
            if _px_icon_blue(px[bx0 + i, y]):
                run += 1
            cur[i + 1] = prev[i + 1] + run
    found: list[tuple[int, int, int]] = []
    for j in range(h - ih + 1):
        top, bot = ps[j], ps[j + ih]
        for i in range(w - iw + 1):
            c = bot[i + iw] - top[i + iw] - bot[i] + top[i]
            if c >= INFO_MODAL_ICON_BLUE_MIN:
                found.append((c, bx0 + i, by0 + j))
    found.sort(reverse=True)
    kept: list[tuple[int, int, int]] = []
    for c, x, y in found:
        if any(abs(x - kx) < iw and abs(y - ky) < ih for _, kx, ky in kept):
            continue
        kept.append((c, x, y))
        if len(kept) >= max_candidates:
            break
    return kept


def _measure_icon_blob(px, sx: int, sy: int, width: int, height: int,
                       cap: int = 40000) -> Optional[tuple[int, int, int, int, int]]:
    """Measure the icon's ACTUAL extent: the connected blob of icon-blue pixels
    reached from the centre of the seed window at (sx, sy).

    Returns (x0, y0, x1, y1, pixel_count), or None if nothing blue is in the
    window or the blob runs away (`cap`), which is what a full-screen blue wash
    would do. Seeding from the pixel nearest the window CENTRE matters: seeding
    from the first blue pixel in raster order latches onto an anti-aliasing
    speck at the icon's edge and measures a 3x2 box."""
    iw, ih = INFO_MODAL_ICON_W, INFO_MODAL_ICON_H
    cx, cy = sx + iw // 2, sy + ih // 2
    seed = None
    best_d = None
    for y in range(sy, min(height, sy + ih)):
        for x in range(sx, min(width, sx + iw)):
            if _px_icon_blue(px[x, y]):
                d = (x - cx) ** 2 + (y - cy) ** 2
                if best_d is None or d < best_d:
                    best_d, seed = d, (x, y)
    if seed is None:
        return None
    seen = {seed}
    stack = [seed]
    n = 0
    x0 = x1 = seed[0]
    y0 = y1 = seed[1]
    while stack:
        x, y = stack.pop()
        n += 1
        if n > cap:
            return None
        if x < x0: x0 = x
        if x > x1: x1 = x
        if y < y0: y0 = y
        if y > y1: y1 = y
        for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
            if 0 <= nx < width and 0 <= ny < height and (nx, ny) not in seen \
                    and _px_icon_blue(px[nx, ny]):
                seen.add((nx, ny))
                stack.append((nx, ny))
    return (x0, y0, x1, y1, n)


def _icon_box_ok(px, box: tuple[int, int, int, int, int],
                 width: int, height: int) -> bool:
    """Validate a MEASURED icon blob: shape first, then the dialog around it.

    Shape checks (size range, near-square aspect, disc-like fill) are sanity
    bounds that reject blue panels and title bars structurally. The white
    margin + white body probes are the real discriminator between a dialog and
    a data screen, and are measured from the blob's own edges so they work at
    any icon size."""
    x0, y0, x1, y1, n = box
    w, h = x1 - x0 + 1, y1 - y0 + 1
    if not (INFO_MODAL_ICON_MIN_SIDE <= w <= INFO_MODAL_ICON_MAX_SIDE):
        return False
    if not (INFO_MODAL_ICON_MIN_SIDE <= h <= INFO_MODAL_ICON_MAX_SIDE):
        return False
    a_lo, a_hi = INFO_MODAL_ICON_ASPECT
    if not (a_lo <= w / float(h) <= a_hi):
        return False
    f_lo, f_hi = INFO_MODAL_ICON_FILL
    if not (f_lo <= n / float(w * h) <= f_hi):
        return False
    cy = (y0 + y1) // 2
    if not (0 <= cy < height):
        return False
    for dx in INFO_MODAL_MARGIN_DX:
        left, right = x0 - dx, x1 + dx
        if left < 0 or right >= width:
            return False
        if not (_px_white(px[left, cy]) and _px_white(px[right, cy])):
            return False
    d0, d1, step = INFO_MODAL_BODY_DY
    white = total = 0
    for dy in range(d0, d1, step):
        y = cy + dy
        if y >= height:
            break
        for x in range(8, width, INFO_MODAL_BODY_DX_STEP):
            total += 1
            if _px_white(px[x, y]):
                white += 1
    if total == 0:
        return False
    return white / total >= INFO_MODAL_BODY_WHITE_MIN


def _find_modal_back_arrow(px, icon: tuple[int, int, int, int], width: int,
                           height: int) -> Optional[tuple[int, int]]:
    """Locate the modal's own back-arrow button: a yellow curved arrow on a
    dark-navy rounded button, drawn top-left INSIDE the dialog.

    The search box is pinned well left of the icon and level with it, so the
    bottom action buttons — which also carry yellow glyphs, e.g. the warning
    triangle on the acknowledge ("quittieren") control — are structurally out
    of reach."""
    ix0, iy0, ix1, iy1 = icon
    x_max = ix0 - 100
    if x_max <= 0:
        return None
    y0 = max(0, iy0 - 40)
    y1 = min(height - 1, iy1 + 60)
    xs: list[int] = []
    ys: list[int] = []
    for y in range(y0, y1 + 1):
        for x in range(0, x_max):
            if _px_arrow_yellow(px[x, y]):
                xs.append(x)
                ys.append(y)
    if len(xs) < INFO_MODAL_BACK_ARROW_MIN_YELLOW:
        return None
    bx0, bx1 = min(xs), max(xs)
    by0, by1 = min(ys), max(ys)
    # A compact glyph, not scattered yellow noise spread across the dialog.
    if not (12 <= bx1 - bx0 <= 90 and 12 <= by1 - by0 <= 90):
        return None
    # ...sitting on a navy button: sample the frame the glyph is drawn on.
    fx0, fy0 = max(0, bx0 - 12), max(0, by0 - 12)
    fx1, fy1 = min(width - 1, bx1 + 12), min(height - 1, by1 + 12)
    navy = total = 0
    for y in range(fy0, fy1 + 1, 2):
        for x in range(fx0, fx1 + 1, 2):
            total += 1
            if _px_navy(px[x, y]):
                navy += 1
    if total == 0 or navy / total < INFO_MODAL_BACK_ARROW_NAVY_MIN:
        return None
    return ((bx0 + bx1) // 2, (by0 + by1) // 2)


def _find_modal_ok_button(px, icon: tuple[int, int, int, int], width: int,
                          height: int) -> Optional[tuple[int, int]]:
    """Locate a SINGLE centred bright-blue OK button below the icon.

    Returns None when the dialog's button row holds more than one button: those
    are action buttons, and picking one to escape could change heater state.
    Refusing is the safe answer — the caller escalates instead of guessing."""
    y_start = icon[3] + 60
    best_y = -1
    best_span = 0
    best_runs: list[tuple[int, int]] = []
    for y in range(y_start, height):
        runs: list[tuple[int, int]] = []
        start: Optional[int] = None
        for x in range(width):
            if _px_button_blue(px[x, y]):
                if start is None:
                    start = x
            elif start is not None:
                if x - start >= INFO_MODAL_OK_MIN_RUN_PX:
                    runs.append((start, x - 1))
                start = None
        if start is not None and width - start >= INFO_MODAL_OK_MIN_RUN_PX:
            runs.append((start, width - 1))
        span = sum(b - a for a, b in runs)
        if runs and span > best_span:
            best_span, best_y, best_runs = span, y, runs
    if len(best_runs) != 1:
        return None
    rx0, rx1 = best_runs[0]
    cx = (rx0 + rx1) // 2
    if abs(cx - width // 2) > INFO_MODAL_OK_MAX_OFF_CENTRE:
        return None
    # Vertical extent: rows whose blue run still covers most of the button.
    need = max(1, (rx1 - rx0) // 2)
    top = bot = best_y
    for y in range(max(0, best_y - 80), min(height, best_y + 80)):
        c = sum(1 for x in range(rx0, rx1 + 1) if _px_button_blue(px[x, y]))
        if c >= need:
            top = min(top, y)
            bot = max(bot, y)
    return (cx, (top + bot) // 2)


_INFO_MODAL_CACHE_ATTR = "_solarfocus_info_modal"

def find_info_modal(img: Image.Image) -> Optional[InfoModal]:
    """Detect an info-type alert dialog and work out how to leave it safely.

    Shape-based and offset-tolerant: any layout variant that draws the blue "i"
    on a white dialog is caught, wherever the dialog sits on the display. The
    result is memoised on the Image (each cycle captures a fresh one), because
    `_identify_screen` and the dismiss path both need it."""
    cached = getattr(img, _INFO_MODAL_CACHE_ATTR, False)
    if cached is not False:
        return cached
    rgb = img.convert("RGB")
    px = rgb.load()
    width, height = rgb.size
    result: Optional[InfoModal] = None
    seen_boxes: set[tuple[int, int, int, int]] = set()
    for _blue, ax, ay in _info_modal_icon_candidates(px):
        blob = _measure_icon_blob(px, ax, ay, width, height)
        if blob is None:
            continue
        icon = blob[:4]
        # Overlapping seed windows resolve to the SAME blob; measure it once.
        if icon in seen_boxes:
            continue
        seen_boxes.add(icon)
        if not _icon_box_ok(px, blob, width, height):
            continue
        xy = _find_modal_back_arrow(px, icon, width, height)
        via: Optional[str] = "back_arrow" if xy else None
        if xy is None:
            xy = _find_modal_ok_button(px, icon, width, height)
            via = "ok_button" if xy else None
        ix0, iy0, ix1, iy1 = icon
        result = InfoModal(icon_box=(ix0, iy0, ix1 - ix0 + 1, iy1 - iy0 + 1),
                           dismiss_xy=xy, dismiss_via=via)
        break
    try:
        setattr(img, _INFO_MODAL_CACHE_ATTR, result)
    except (AttributeError, TypeError):   # pragma: no cover - exotic Image impls
        pass
    return result


def looks_like_info_modal(img: Image.Image) -> bool:
    """True if `img` is one of the heater's info-type alert dialogs (blue "i"
    icon on a white dialog), regardless of body text OR dialog offset.

    Kept as a boolean predicate because detection and dismissability are
    separate questions: a modal we cannot safely dismiss is still a modal, and
    must still take precedence over whatever is drawn underneath it."""
    return find_info_modal(img) is not None

# =============================================================================
# Template-matching OCR (deterministic, CPU-independent)
# =============================================================================
#
# Tesseract's LSTM engine produces different output on different CPU SIMD paths
# (AVX2 on the k8s nodes, AVX512 on the dev host), which was consistently
# misreading og_h and fussbodenheizung_h on the Betriebsstundenzähler p3 screen.
# Templates sidestep the whole LSTM by comparing binarized digit glyphs pixel-
# wise against per-digit PNG templates captured once from a known-good render.
# Same pixels → same glyphs → same output, regardless of CPU.

TEMPLATES_DIR = Path(__file__).parent / "templates"
TEMPLATE_BINARIZE_THRESHOLD = 128   # grey < this → dark (digit ink)
TEMPLATE_COL_MIN_DARK = 1           # ≥1 dark pixel → column is part of a glyph

_TEMPLATE_CACHE: Optional[dict[str, Image.Image]] = None

def _load_templates() -> dict[str, Image.Image]:
    """Lazy-load digit templates from ./templates/<d>.png as binarized L-mode."""
    global _TEMPLATE_CACHE
    if _TEMPLATE_CACHE is not None:
        return _TEMPLATE_CACHE
    loaded: dict[str, Image.Image] = {}
    if TEMPLATES_DIR.exists():
        for p in sorted(TEMPLATES_DIR.glob("*.png")):
            digit = p.stem
            if digit in "0123456789":
                loaded[digit] = _binarize(Image.open(p).convert("L"))
    _TEMPLATE_CACHE = loaded
    return loaded

def _binarize(gray: Image.Image) -> Image.Image:
    """Threshold a grayscale PIL image to pure black/white."""
    return gray.point(lambda p: 0 if p < TEMPLATE_BINARIZE_THRESHOLD else 255, mode="L")

def _segment_digits(crop_img: Image.Image) -> list[Image.Image]:
    """Split a horizontal strip into per-digit sub-crops by column-scan whitespace
    detection. Returns list of binarized glyph crops, each tight-cropped in x and y.
    Empty list if no dark pixels found."""
    gray = crop_img.convert("L")
    binarized = _binarize(gray)
    w, h = binarized.size
    px = binarized.load()

    # column-scan: True where column has ≥TEMPLATE_COL_MIN_DARK dark pixels
    col_has_ink = [
        sum(1 for y in range(h) if px[x, y] == 0) >= TEMPLATE_COL_MIN_DARK
        for x in range(w)
    ]
    # find runs of ink columns → each run is one glyph
    runs: list[tuple[int, int]] = []
    start = None
    for x, ink in enumerate(col_has_ink):
        if ink and start is None:
            start = x
        elif not ink and start is not None:
            runs.append((start, x))
            start = None
    if start is not None:
        runs.append((start, w))

    glyphs: list[Image.Image] = []
    for x0, x1 in runs:
        # vertical tight-crop within this run
        col_slice = binarized.crop((x0, 0, x1, h))
        spx = col_slice.load()
        cw, ch = col_slice.size
        top, bot = 0, ch
        for y in range(ch):
            if any(spx[x, y] == 0 for x in range(cw)):
                top = y
                break
        for y in range(ch - 1, -1, -1):
            if any(spx[x, y] == 0 for x in range(cw)):
                bot = y + 1
                break
        if bot > top:
            glyphs.append(col_slice.crop((0, top, cw, bot)))
    return glyphs

def _match_glyph(glyph: Image.Image, templates: dict[str, Image.Image]) -> Optional[str]:
    """Return the digit whose template is closest to `glyph` (by sum of
    pixelwise absolute difference after resizing glyph to template size).
    None if no templates loaded."""
    if not templates:
        return None
    from PIL import ImageChops
    best_digit: Optional[str] = None
    best_score = float("inf")
    for digit, tpl in templates.items():
        resized = glyph.resize(tpl.size, Image.LANCZOS)
        resized = _binarize(resized)
        diff = ImageChops.difference(resized, tpl)
        score = sum(diff.get_flattened_data())
        if score < best_score:
            best_score = score
            best_digit = digit
    return best_digit

def ocr_digits_template(img: Image.Image, region: tuple[int, int, int, int]) -> str:
    """Deterministic digit OCR via template matching. Returns empty string
    on failure (no templates loaded, no glyphs found, or all glyphs below
    confidence threshold)."""
    templates = _load_templates()
    if not templates:
        return ""
    strip = crop(img, region)
    glyphs = _segment_digits(strip)
    if not glyphs:
        return ""
    digits: list[str] = []
    for g in glyphs:
        d = _match_glyph(g, templates)
        if d is None:
            # Partial result is worse than no result — let sanity_check fail
            # the cycle so we notice rather than publish garbage.
            return ""
        digits.append(d)
    return "".join(digits)

# =============================================================================
# MQTT
# =============================================================================

class MqttBroker:
    def __init__(self):
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"{MQTT_DEVICE_ID}-scraper",
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.pause_state: bool = False  # mirrors retained solarfocus/scraper/pause
        # Consecutive cycles that checked for an alert and found none. See the
        # ALERT LIFECYCLE note on _handle_alert_modal.
        self.alert_absent_streak: int = 0
        # name -> monotonic timestamp of an operator command awaiting execution.
        # Commands are executed by the CYCLE, never on this callback thread:
        # VNC is serialised by COORD.try_begin_cycle(), so clicking from here
        # would race whatever the in-flight cycle is doing on the panel.
        self.pending_commands: dict[str, float] = {}
        self.last_values: dict[str, str] = {}  # field -> last retained value (string)
        self._lock = threading.Lock()

    def connect(self) -> None:
        # Mid-run drops (node reboot, broker restart): paho's loop thread
        # auto-reconnects on its own once the first connection has succeeded —
        # bound its backoff to the same cap as the initial connect.
        # Last will: if the pod dies without a clean shutdown, the broker marks
        # the heater sensors unavailable for us. Without this, a hard pod loss
        # leaves 38 retained values looking like live readings forever.
        self.client.will_set(f"{MQTT_TOPIC_PREFIX}/scraper/availability",
                             "offline", qos=0, retain=True)
        self.client.reconnect_delay_set(
            min_delay=int(MQTT_CONNECT_BACKOFF_INITIAL_SECONDS),
            max_delay=int(MQTT_CONNECT_BACKOFF_MAX_SECONDS),
        )
        self._connect_with_backoff()
        self.client.loop_start()

    def _connect_with_backoff(self, sleep=time.sleep) -> None:
        """Retry the initial connect with exponential backoff (capped) until the
        broker accepts us, instead of raising and crash-looping the process.
        `sleep` is injectable so the retry path is unit-testable without waiting.
        """
        delay = MQTT_CONNECT_BACKOFF_INITIAL_SECONDS
        attempt = 0
        while True:
            attempt += 1
            try:
                self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                if attempt > 1:
                    event(logging.INFO, "mqtt_connect_recovered",
                          "MQTT broker reachable after retries",
                          attempts=attempt, host=MQTT_HOST, port=MQTT_PORT)
                return
            except OSError as e:
                # ConnectionRefusedError / timeout / DNS failure are all OSError.
                event(logging.WARNING, "mqtt_connect_retry",
                      "MQTT broker unreachable; will retry",
                      attempt=attempt, error=str(e), retry_in_s=round(delay, 1),
                      host=MQTT_HOST, port=MQTT_PORT)
                sleep(delay)
                delay = min(delay * 2, MQTT_CONNECT_BACKOFF_MAX_SECONDS)

    def disconnect(self) -> None:
        self.client.loop_stop()
        self.client.disconnect()

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        # Unexpected drop (reason_code != 0): paho's loop thread will reconnect
        # automatically per reconnect_delay_set — just log it, don't exit.
        if reason_code:
            event(logging.WARNING, "mqtt_disconnected",
                  "MQTT connection lost; auto-reconnecting",
                  reason_code=str(reason_code), host=MQTT_HOST, port=MQTT_PORT)

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        event(logging.INFO, "mqtt_connected", "MQTT connected", host=MQTT_HOST, port=MQTT_PORT)
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/scraper/pause")
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/scraper/pause/set")
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/+/available")
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/command/+/set")
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/+")  # capture retained sensor values

    def _on_message(self, client, userdata, msg):
        topic = msg.topic
        payload = msg.payload.decode("utf-8", errors="replace")
        if topic == f"{MQTT_TOPIC_PREFIX}/scraper/pause":
            with self._lock:
                self.pause_state = payload.strip().lower() in ("on", "true", "1")
        elif topic == f"{MQTT_TOPIC_PREFIX}/scraper/pause/set":
            normalized = "on" if payload.strip().lower() in ("on", "true", "1") else "off"
            client.publish(f"{MQTT_TOPIC_PREFIX}/scraper/pause", normalized, qos=0, retain=True)
        elif (topic.startswith(f"{MQTT_TOPIC_PREFIX}/")
              and topic.endswith("/available")
              and topic.count("/") == MQTT_TOPIC_PREFIX.count("/") + 2):
            # Adopt the retained availability the broker is already holding.
            # _FIELD_AVAILABLE is in-memory, so without this a restart has no
            # idea a field was offline and re-announces it online.
            field = topic[len(MQTT_TOPIC_PREFIX) + 1:-len("/available")]
            _FIELD_AVAILABLE[field] = payload.strip().lower() == "online"
        elif (topic.startswith(f"{MQTT_TOPIC_PREFIX}/command/")
              and topic.endswith("/set")):
            name = topic[len(MQTT_TOPIC_PREFIX) + len("/command/"):-len("/set")]
            if msg.retain:
                # A retained command is a replay, not an instruction. Refusing
                # it is the whole point of COMMAND_MAX_AGE_SECONDS' sibling
                # guard — do not let a broker restart press a button.
                event(logging.WARNING, "command_retained_ignored",
                      "ignoring RETAINED command message — commands are "
                      "one-shot and must be published non-retained",
                      command=name)
                return
            with self._lock:
                self.pending_commands[name] = time.monotonic()
            event(logging.WARNING, "command_queued",
                  "operator command queued for the next cycle", command=name)
        elif topic.startswith(f"{MQTT_TOPIC_PREFIX}/") and "/" not in topic[len(MQTT_TOPIC_PREFIX) + 1:]:
            field = topic[len(MQTT_TOPIC_PREFIX) + 1:]
            with self._lock:
                self.last_values[field] = payload

    def note_alert_seen(self) -> None:
        """An alert was detected this cycle — the condition is still live."""
        with self._lock:
            self.alert_absent_streak = 0

    def note_alert_absent(self) -> int:
        """A cycle checked for an alert and found none. Returns the new streak."""
        with self._lock:
            self.alert_absent_streak += 1
            return self.alert_absent_streak

    def take_pending_command(self, name: str) -> bool:
        """Claim a queued command, if one is fresh enough to still be meant.

        Single-shot by construction: the entry is removed whether or not it is
        acted on, so a command that cannot be executed this cycle is dropped
        rather than retried forever against a panel whose state has moved on.
        """
        with self._lock:
            ts = self.pending_commands.pop(name, None)
        if ts is None:
            return False
        age = time.monotonic() - ts
        if age > COMMAND_MAX_AGE_SECONDS:
            event(logging.WARNING, "command_expired",
                  "dropping stale command without executing it",
                  command=name, age_s=round(age, 1),
                  max_age_s=COMMAND_MAX_AGE_SECONDS)
            return False
        return True

    def publish_command_result(self, name: str, ok: bool, detail: str) -> None:
        """Report what happened, so a button press is never silently swallowed."""
        self.publish(f"{MQTT_TOPIC_PREFIX}/command/{name}/result",
                     ("ok: " if ok else "refused: ") + detail, retain=True)

    def is_paused(self) -> bool:
        with self._lock:
            return self.pause_state

    def get_last(self, field: str) -> Optional[str]:
        with self._lock:
            return self.last_values.get(field)

    def publish(self, topic: str, payload, retain: bool = False) -> None:
        if not isinstance(payload, (str, bytes)):
            payload = json.dumps(payload)
        self.client.publish(topic, payload, qos=0, retain=retain)

# =============================================================================
# HA discovery
# =============================================================================

DEVICE_BLOCK = {
    "identifiers": [MQTT_DEVICE_ID],
    "manufacturer": "Solarfocus",
    "model": "pellet^top",
    "name": "Solarfocus Pellet Heater",
}

def publish_discovery(broker: MqttBroker) -> None:
    for field, meta in SENSORS.items():
        topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/{field}/config"
        cfg = {
            "name": meta.name,
            "unique_id": f"{MQTT_DEVICE_ID}_{field}",
            "object_id": f"{MQTT_DEVICE_ID}_{field}",
            "state_topic": f"{MQTT_TOPIC_PREFIX}/{field}",
            # Heater readings ONLY, and gated on TWO independent signals with
            # availability_mode "all" — the entity is available only if both say
            # so. Deliberately NOT applied to the scraper's own diagnostic
            # entities below (status, last_run, alert/*): those must stay
            # readable precisely when the heater sensors are unavailable, since
            # they are what explain WHY.
            #
            #   scraper/availability  — the whole cycle failed, no fresh values.
            #   <field>/available     — this ONE field stopped reading while the
            #                           rest of the cycle succeeded. Clearing the
            #                           retained state topic would not fix that:
            #                           the retain flag only governs what the
            #                           broker replays to NEW subscribers, so a
            #                           connected HA would keep the stale value
            #                           in its state machine regardless.
            #                           Availability is a real message HA acts on.
            "availability": [
                {"topic": f"{MQTT_TOPIC_PREFIX}/scraper/availability",
                 "payload_available": "online", "payload_not_available": "offline"},
                {"topic": _field_availability_topic(field),
                 "payload_available": "online", "payload_not_available": "offline"},
            ],
            "availability_mode": "all",
            "device": DEVICE_BLOCK,
        }
        if meta.unit:
            cfg["unit_of_measurement"] = meta.unit
        if meta.device_class:
            cfg["device_class"] = meta.device_class
        if meta.state_class:
            cfg["state_class"] = meta.state_class
        broker.publish(topic, cfg, retain=True)
        # Availability is deliberately NOT seeded here any more.
        #
        # It used to publish a retained "online" for every field whose in-memory
        # state was unknown — which, because _FIELD_AVAILABLE is in-memory, is
        # EVERY field on EVERY pod start. That overwrote the retained "offline"
        # of a field that was legitimately unavailable, while its stale retained
        # value was still sitting on the value topic. So each restart
        # re-advertised stale readings as live for the ~3 cycles it took the
        # streak to re-trip — the exact "serving a stale value as live" failure
        # the availability work was built to end. It is also what made every
        # restart emit a 46-field field_available burst.
        #
        # Nothing needs seeding: the availability topics are retained, so HA
        # still has the last known state across a restart, and the first cycle
        # publishes "online" for every field that actually reads (see run_cycle).
        # A field that has genuinely never been seen stays unavailable until it
        # reads once, which is the honest answer rather than an optimistic one.

    # pause switch
    sw_topic = f"{MQTT_DISCOVERY_PREFIX}/switch/{MQTT_DEVICE_ID}/pause/config"
    broker.publish(sw_topic, {
        "name": "Scraper Pause",
        "unique_id": f"{MQTT_DEVICE_ID}_pause",
        "object_id": f"{MQTT_DEVICE_ID}_pause",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/scraper/pause",
        "command_topic": f"{MQTT_TOPIC_PREFIX}/scraper/pause/set",
        "payload_on": "on",
        "payload_off": "off",
        "state_on": "on",
        "state_off": "off",
        "device": DEVICE_BLOCK,
    }, retain=True)

    # "Lagerraum befüllt" button. A button, not a switch: it is a momentary
    # instruction to the heater, with no state of its own to mirror.
    btn_topic = f"{MQTT_DISCOVERY_PREFIX}/button/{MQTT_DEVICE_ID}/lagerraum_befuellt/config"
    broker.publish(btn_topic, {
        "name": "Lagerraum befüllt",
        "unique_id": f"{MQTT_DEVICE_ID}_lagerraum_befuellt",
        "object_id": f"{MQTT_DEVICE_ID}_lagerraum_befuellt",
        "command_topic": f"{MQTT_TOPIC_PREFIX}/command/lagerraum_befuellt/set",
        "payload_press": "press",
        "icon": "mdi:silo",
        "device": DEVICE_BLOCK,
    }, retain=True)
    # What happened to the last press. Without this a refused command looks
    # identical to one that worked.
    broker.publish(
        f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/lagerraum_befuellt_result/config", {
            "name": "Lagerraum befüllt Ergebnis",
            "unique_id": f"{MQTT_DEVICE_ID}_lagerraum_befuellt_result",
            "object_id": f"{MQTT_DEVICE_ID}_lagerraum_befuellt_result",
            "state_topic": f"{MQTT_TOPIC_PREFIX}/command/lagerraum_befuellt/result",
            "icon": "mdi:information-outline",
            "device": DEVICE_BLOCK,
        }, retain=True)

    # RETIRED: the "Clear Heater Service Alert" button and its alert/latched
    # topic. The manual latch assumed HA was the only place the operator would
    # see a maintenance reminder; it is not — the Solarfocus vendor app carries
    # the same message, so alert/active no longer needs a human to release it
    # (it now auto-clears after ALERT_CLEAR_CONFIRM_CYCLES quiet cycles).
    #
    # These two publishes are the MIGRATION, not leftovers. Both topics were
    # published RETAINED, so deleting the code alone would leave the broker
    # replaying them forever: HA would keep showing an orphaned button that
    # commands nothing, and a stale alert/latched value. An empty retained
    # payload on a discovery topic is how HA is told to remove an entity.
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/button/{MQTT_DEVICE_ID}/alert_reset/config",
                   "", retain=True)
    broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/latched", "", retain=True)

    # status sensor
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/scraper_status/config", {
        "name": "Scraper Status",
        "unique_id": f"{MQTT_DEVICE_ID}_scraper_status",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/scraper/status",
        "device": DEVICE_BLOCK,
    }, retain=True)

    # Last-run timestamp. The scraper publishes a fresh tz-aware ISO8601 string
    # to scraper/last_run after every successful cycle. HA's MQTT integration
    # silently drops state-equal updates (no last_changed bump), which is why
    # binding a "last run" tile to scraper_status.last_changed shows a stale
    # time across long stretches of `ok`. This separate timestamp entity
    # always changes, so HA always records the new value.
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/scraper_last_run/config", {
        "name": "Scraper Last Run",
        "unique_id": f"{MQTT_DEVICE_ID}_scraper_last_run",
        "object_id": f"{MQTT_DEVICE_ID}_scraper_last_run",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/scraper/last_run",
        "device_class": "timestamp",
        "device": DEVICE_BLOCK,
    }, retain=True)

    # Alert entities — binary_sensor for active flag, text sensors for the
    # most recent title + body (retained, so they survive a scraper restart).
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/binary_sensor/{MQTT_DEVICE_ID}/alert_active/config", {
        "name": "Alert Active",
        "unique_id": f"{MQTT_DEVICE_ID}_alert_active",
        "object_id": f"{MQTT_DEVICE_ID}_alert_active",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/alert/active",
        "payload_on": "on",
        "payload_off": "off",
        "device_class": "problem",
        "device": DEVICE_BLOCK,
    }, retain=True)
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/alert_title/config", {
        "name": "Alert Title",
        "unique_id": f"{MQTT_DEVICE_ID}_alert_title",
        "object_id": f"{MQTT_DEVICE_ID}_alert_title",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/alert/title",
        "device": DEVICE_BLOCK,
    }, retain=True)
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/alert_body/config", {
        "name": "Alert Body",
        "unique_id": f"{MQTT_DEVICE_ID}_alert_body",
        "object_id": f"{MQTT_DEVICE_ID}_alert_body",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/alert/body",
        "device": DEVICE_BLOCK,
    }, retain=True)
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/sensor/{MQTT_DEVICE_ID}/alert_last_seen/config", {
        "name": "Alert Last Seen",
        "unique_id": f"{MQTT_DEVICE_ID}_alert_last_seen",
        "object_id": f"{MQTT_DEVICE_ID}_alert_last_seen",
        "state_topic": f"{MQTT_TOPIC_PREFIX}/alert/last_seen",
        "device_class": "timestamp",
        "device": DEVICE_BLOCK,
    }, retain=True)

    # Last-error image — on a navigation failure, _handle_nav_fail() publishes
    # the framebuffer it got stuck on (base64 PNG, retained) to
    # scraper/last_error_image. Surfacing it as an HA `image.` entity lets a
    # dashboard picture-card show the exact screen the scraper aborted on
    # (e.g. an unrecognised modal) instead of the operator only seeing a
    # Prometheus alert. image_encoding=b64 matches the base64 payload;
    # content_type=image/png matches what we publish; diagnostic category so
    # it groups with the other scraper-health entities. Retained discovery, so
    # the entity survives a scraper/HA restart and the last stuck-frame stays
    # visible until the next failure overwrites it.
    broker.publish(f"{MQTT_DISCOVERY_PREFIX}/image/{MQTT_DEVICE_ID}/last_error_image/config", {
        "name": "Last Error Image",
        "unique_id": f"{MQTT_DEVICE_ID}_last_error_image",
        "object_id": f"{MQTT_DEVICE_ID}_last_error_image",
        "image_topic": f"{MQTT_DIAG_TOPIC_PREFIX}/scraper/last_error_image",
        "image_encoding": "b64",
        "content_type": "image/png",
        "entity_category": "diagnostic",
        "device": DEVICE_BLOCK,
    }, retain=True)
    # MIGRATION: the image used to be published RETAINED under MQTT_TOPIC_PREFIX,
    # so the broker would replay it into `solarfocus/#` forever. Clear it once.
    # Removable after every broker has seen this build.
    broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/last_error_image", "", retain=True)

    # Per-probe fill indicators. on=green (has pellets), off=red (empty).
    # device_class is deliberately omitted — these aren't "problems" in the HA
    # sense (any single empty probe is normal during a suck cycle), and the
    # count of empty probes crossing info_leerer_sonden is the alertable signal.
    for i in PROBE_DOT_REGIONS:
        field = f"pellet_probe_{i}_full"
        broker.publish(f"{MQTT_DISCOVERY_PREFIX}/binary_sensor/{MQTT_DEVICE_ID}/{field}/config", {
            "name": f"Pellet Probe {i}",
            "unique_id": f"{MQTT_DEVICE_ID}_{field}",
            "object_id": f"{MQTT_DEVICE_ID}_{field}",
            "state_topic": f"{MQTT_TOPIC_PREFIX}/{field}",
            "payload_on": "on",
            "payload_off": "off",
            "device": DEVICE_BLOCK,
        }, retain=True)

# =============================================================================
# Coordinator — single owner of state machine + cycle exclusion
# =============================================================================

@dataclass
class ValueRecord:
    value: object
    ts: float  # unix time when last recorded

    def iso(self) -> str:
        return datetime.fromtimestamp(self.ts, timezone.utc).isoformat(timespec="seconds")

    def age_s(self) -> float:
        return max(0.0, time.time() - self.ts)


class Coordinator:
    """Single owner of scraper runtime state. Serializes cycles and exposes
    a thread-safe snapshot for the HTTP UI.

    Concurrency:
      - `state_lock` is held briefly for every read/write of shared state.
      - `cycle_running` is the gate: `try_begin_cycle()` returns False if a
        cycle is already in flight, so a second caller bails fast (busy).
      - VNC/OCR work happens OUTSIDE the lock; phase updates take the lock
        for milliseconds at phase boundaries.
    """
    def __init__(self):
        self.state_lock = threading.Lock()
        # Cycle status
        self.cycle_running: bool = False
        self.cycle_phase: str = "idle"          # idle|connecting|navigating|ocr|publishing|done|error
        self.cycle_phase_detail: str = ""        # eg "→ heizkreise_og"
        self.cycle_started_ts: float = 0.0
        self.cycle_completed_ts: float = 0.0
        self.last_duration_s: float = 0.0
        self.last_status: str = "(none)"         # ok|busy|navigation_failed|sanity_failed|paused|maintenance|error
        self.last_error: Optional[str] = None
        # Maintenance mode: in-process kill switch toggled from the status page's
        # Stop/Start buttons. Deliberately not MQTT-backed so it works even when
        # the broker is unreachable. Not persisted across pod restarts — a fresh
        # pod comes back in normal running mode.
        self.maintenance_mode: bool = False
        # State machine snapshot
        self.current_screen: Optional[str] = None
        self.target_screen: Optional[str] = None
        self.last_screenshot_png: Optional[bytes] = None
        self.last_screenshot_ts: float = 0.0
        self.last_screenshot_screen: Optional[str] = None
        # Per-screen captures for debugging capture-timing / OCR-misread issues.
        # Indexed by screen name. Populated on every successful capture so that
        # `/screenshot/<screen>.png` can serve the latest image of that screen.
        self.per_screen_captures: dict[str, tuple[bytes, float]] = {}
        # The capture each field last FAILED to read from — read nothing, or
        # read a value the sanity pipeline rejected — keyed by field.
        #
        # per_screen_captures is overwritten every cycle, so the frame behind an
        # intermittent OCR miss is gone within one interval — which is why
        # og_vorlauftemperatur (missing ~0.7% of cycles while its row is on
        # screen, unlike og_vorlaufsolltemperatur whose row legitimately
        # vanishes) went unfixed: nobody could ever see a failing frame. Served
        # at /screenshot/miss/<field>.png. Holds a reference to the PNG that was
        # already encoded at capture time, so a miss costs nothing to record,
        # and memory is bounded by the number of fields.
        self.miss_captures: dict[str, tuple[bytes, float, str]] = {}
        # Field values + recording timestamps
        self.values: dict[str, ValueRecord] = {}

    def try_begin_cycle(self) -> bool:
        with self.state_lock:
            if self.cycle_running:
                return False
            self.cycle_running = True
            self.cycle_phase = "connecting"
            self.cycle_phase_detail = ""
            self.cycle_started_ts = time.time()
            self.last_error = None
            return True

    def end_cycle(self, status: str, error: Optional[str] = None) -> None:
        with self.state_lock:
            self.cycle_running = False
            self.cycle_phase = "done" if status in ("ok", "paused", "maintenance", "partial") else "error"
            self.last_status = status
            if error is not None:
                self.last_error = error
            self.cycle_completed_ts = time.time()
            self.last_duration_s = self.cycle_completed_ts - self.cycle_started_ts

    def set_phase(self, phase: str, detail: str = "") -> None:
        with self.state_lock:
            self.cycle_phase = phase
            self.cycle_phase_detail = detail

    def set_target(self, target: Optional[str]) -> None:
        with self.state_lock:
            self.target_screen = target

    def set_current_screen(self, screen: Optional[str]) -> None:
        """Lightweight update of the current-screen pointer without capturing
        a new PNG. Used after the post-cycle return-to-main navigation so the
        status page reflects the heater's actual parked state, not just the
        last OCR'd page."""
        with self.state_lock:
            self.current_screen = screen

    def update_after_capture(self, screen: Optional[str], img: Image.Image) -> None:
        buf = BytesIO()
        img.save(buf, format="PNG")
        png = buf.getvalue()
        now = time.time()
        with self.state_lock:
            self.current_screen = screen
            self.last_screenshot_png = png
            self.last_screenshot_ts = now
            self.last_screenshot_screen = screen
            if screen:
                self.per_screen_captures[screen] = (png, now)

    def get_screen_png(self, screen: str) -> Optional[tuple[bytes, float]]:
        with self.state_lock:
            return self.per_screen_captures.get(screen)

    def record_miss(self, field: str, screen: str) -> None:
        """Remember the frame `field` just failed to read from."""
        with self.state_lock:
            entry = self.per_screen_captures.get(screen)
            if entry is not None:
                png, ts = entry
                self.miss_captures[field] = (png, ts, screen)

    def get_miss_png(self, field: str) -> Optional[tuple[bytes, float, str]]:
        with self.state_lock:
            return self.miss_captures.get(field)

    def record_value(self, field: str, value: object) -> None:
        with self.state_lock:
            self.values[field] = ValueRecord(value=value, ts=time.time())

    def set_maintenance(self, on: bool) -> None:
        with self.state_lock:
            self.maintenance_mode = on

    def is_maintenance(self) -> bool:
        with self.state_lock:
            return self.maintenance_mode

    def snapshot(self) -> dict:
        with self.state_lock:
            return {
                "cycle_running": self.cycle_running,
                "cycle_phase": self.cycle_phase,
                "cycle_phase_detail": self.cycle_phase_detail,
                "cycle_started_ts": self.cycle_started_ts,
                "cycle_completed_ts": self.cycle_completed_ts,
                "last_duration_s": self.last_duration_s,
                "last_status": self.last_status,
                "last_error": self.last_error,
                "current_screen": self.current_screen,
                "target_screen": self.target_screen,
                "last_screenshot_ts": self.last_screenshot_ts,
                "last_screenshot_screen": self.last_screenshot_screen,
                "maintenance_mode": self.maintenance_mode,
                # Per-screen last-capture timestamp for the status page's
                # Screens table — drops the PNG bytes, keeps only the ts.
                "per_screen_ts": {name: ts for name, (_png, ts)
                                  in self.per_screen_captures.items()},
                "values": dict(self.values),  # shallow copy is fine; ValueRecord is immutable enough
            }

    def get_screenshot_png(self) -> Optional[bytes]:
        with self.state_lock:
            return self.last_screenshot_png


COORD = Coordinator()


def get_last_cycle() -> float:
    """Compatibility shim for /healthz — returns most recent cycle activity."""
    snap = COORD.snapshot()
    return snap["cycle_completed_ts"] or snap["cycle_started_ts"] or 0.0


# =============================================================================
# HTTP server (metrics + healthz + status UI)
# =============================================================================

def _fmt_age(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60:.0f}m{seconds % 60:.0f}s"
    return f"{seconds / 3600:.1f}h"


def _fmt_value(v: object) -> str:
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:g}"
    return html_escape(str(v))


def render_status_html(snap: dict) -> str:
    """Return the static HTML skeleton. Live values come from /events (SSE)
    and are patched into named elements by the embedded JS — so the returned
    HTML does not depend on `snap` at all. The parameter is kept for the
    historical call signature."""
    del snap  # unused; live data arrives via SSE

    # Static portions: screens + edges tables are compile-time data, not
    # runtime state, so we can bake them in server-side once.
    screen_rows_parts: list[str] = []
    for name, s in SCREENS.items():
        cal = ('<span class="text-emerald-700">yes</span>' if s.expected_hash
               else '<span class="text-amber-700">TODO</span>')
        bbox_count = sum(1 for spec in BBOXES.values() if spec.screen == name)
        screen_rows_parts.append(
            f'<tr data-screen="{html_escape(name)}" class="border-b border-slate-100 transition">'
            f'<td class="py-1 pr-2 font-mono">{html_escape(name)}</td>'
            f'<td class="py-1 pr-2 text-slate-600">{html_escape(s.parent or "—")}</td>'
            f'<td class="py-1 pr-2">{cal}</td>'
            f'<td class="py-1 pr-2 text-slate-600">{bbox_count}</td>'
            f'<td class="py-1 text-slate-500 tabular-nums" data-last-scraped>—</td></tr>'
        )
    screens_tbody = "".join(screen_rows_parts)

    edge_rows_parts = "".join(
        f'<li>{html_escape(src)} <span class="text-slate-400">→</span> {html_escape(dst)} '
        f'<span class="text-slate-400">@</span> ({xy[0]}, {xy[1]})</li>'
        for (src, dst), xy in EDGES.items()
    )

    # The template below is a plain string (not an f-string) so Tailwind
    # arbitrary-value syntax like `max-h-[500px]` and JS object literals
    # don't need brace-doubling. Substitution happens via str.replace on
    # well-named sentinels.
    return _STATUS_HTML_TEMPLATE \
        .replace("__SCREENS_COUNT__", str(len(SCREENS))) \
        .replace("__EDGES_COUNT__", str(len(EDGES))) \
        .replace("__SCREENS_TBODY__", screens_tbody) \
        .replace("__EDGES_LIST__", edge_rows_parts)


_STATUS_HTML_TEMPLATE = """<!doctype html>
<html lang="en" class="h-full">
<head>
<meta charset="utf-8">
<title>Solarfocus Scraper</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="data:,">
<script src="/static/tailwind.js"></script>
</head>
<body class="bg-slate-50 text-slate-900 min-h-full antialiased">
<div class="max-w-7xl mx-auto p-6 space-y-4">

<!-- Header: title + action buttons -->
<header class="flex flex-wrap items-center justify-between gap-3">
  <div>
    <h1 class="text-2xl font-semibold tracking-tight">Solarfocus Scraper</h1>
    <p class="text-sm text-slate-500">Live status · pushes via server-sent events</p>
  </div>
  <div class="flex items-center gap-2">
    <span id="running-badge" class="hidden inline-flex items-center gap-1.5 rounded-md bg-sky-100 text-sky-800 px-2.5 py-1 text-xs font-medium ring-1 ring-sky-200">
      <span class="inline-block w-2 h-2 rounded-full bg-sky-500 animate-pulse"></span>
      <span id="running-phase">running</span>
    </span>
    <span id="maintenance-badge" class="hidden inline-flex items-center gap-1.5 rounded-md bg-amber-100 text-amber-900 px-2.5 py-1 text-xs font-semibold ring-1 ring-amber-300">
      ⏸ maintenance
    </span>
    <button id="btn-start" type="button"
      class="inline-flex items-center gap-1.5 rounded-md bg-emerald-600 hover:bg-emerald-500 text-white px-3 py-1.5 text-sm font-medium shadow-sm transition disabled:opacity-50 disabled:cursor-not-allowed">
      <svg class="w-3.5 h-3.5" viewBox="0 0 20 20" fill="currentColor"><path d="M6 4l10 6-10 6V4z"/></svg>
      Start
    </button>
    <button id="btn-stop" type="button"
      class="inline-flex items-center gap-1.5 rounded-md bg-rose-600 hover:bg-rose-500 text-white px-3 py-1.5 text-sm font-medium shadow-sm transition disabled:opacity-50 disabled:cursor-not-allowed">
      <svg class="w-3.5 h-3.5" viewBox="0 0 20 20" fill="currentColor"><rect x="5" y="4" width="10" height="12" rx="1"/></svg>
      Stop
    </button>
  </div>
</header>

<!-- Status strip -->
<div class="bg-white rounded-lg shadow-sm ring-1 ring-slate-200 p-4">
  <div class="flex flex-wrap items-center gap-x-4 gap-y-1 text-sm">
    <span class="text-slate-500">Last cycle</span>
    <span id="status-badge" class="inline-flex items-center rounded-md px-2 py-0.5 text-xs font-medium bg-slate-100 text-slate-600">—</span>
    <span class="text-slate-400">·</span>
    <span class="text-slate-500">finished <span id="cycle-iso" class="text-slate-700 tabular-nums">—</span> (<span id="cycle-age" class="text-slate-700 tabular-nums">—</span> ago)</span>
    <span class="text-slate-400">·</span>
    <span class="text-slate-500">duration <span id="cycle-duration" class="text-slate-700 tabular-nums">—</span></span>
    <span class="text-slate-400">·</span>
    <span class="text-slate-500">current <strong id="current-screen" class="text-slate-900 font-mono">—</strong><span id="target-screen" class="text-slate-600 font-mono"></span></span>
  </div>
  <div id="error-banner" class="hidden mt-3 rounded-md bg-rose-50 border border-rose-200 text-rose-800 px-3 py-2 text-sm">
    <strong>⚠ last error:</strong> <span id="error-text" class="font-mono"></span>
  </div>
</div>

<!-- Grid: screenshot + values -->
<div class="grid grid-cols-1 lg:grid-cols-2 gap-4">
  <div class="bg-white rounded-lg shadow-sm ring-1 ring-slate-200 p-4">
    <div class="flex items-center justify-between mb-3">
      <h2 class="font-semibold text-sm text-slate-700">Last screenshot</h2>
      <span class="text-xs text-slate-500"><span id="screenshot-screen" class="font-mono">—</span> · <span id="screenshot-age" class="tabular-nums">—</span> ago</span>
    </div>
    <img id="screenshot" class="w-full rounded-md ring-1 ring-slate-200" src="/screenshot.png" alt="heater screen">
  </div>
  <div class="bg-white rounded-lg shadow-sm ring-1 ring-slate-200 p-4">
    <div class="flex items-center justify-between mb-3">
      <h2 class="font-semibold text-sm text-slate-700">Values <span id="values-count" class="text-slate-400 font-normal">(0)</span></h2>
      <input id="values-filter" type="search" placeholder="filter…"
        class="text-xs rounded-md border border-slate-300 px-2 py-1 focus:outline-none focus:ring-2 focus:ring-sky-500 focus:border-sky-500">
    </div>
    <div class="max-h-[560px] overflow-y-auto">
      <table class="w-full text-xs">
        <thead class="sticky top-0 bg-white border-b border-slate-200">
          <tr>
            <th class="text-left py-1 pr-2 font-semibold text-slate-600">field</th>
            <th class="text-left py-1 pr-2 font-semibold text-slate-600">value</th>
            <th class="text-left py-1 font-semibold text-slate-600">age</th>
          </tr>
        </thead>
        <tbody id="values-tbody"></tbody>
      </table>
    </div>
  </div>
</div>

<!-- Screens (collapsible) -->
<details class="bg-white rounded-lg shadow-sm ring-1 ring-slate-200 p-4">
  <summary class="font-semibold text-sm text-slate-700 cursor-pointer select-none">Screens <span class="text-slate-400 font-normal">(__SCREENS_COUNT__)</span></summary>
  <table class="w-full text-xs mt-3">
    <thead>
      <tr class="border-b border-slate-200">
        <th class="text-left py-1 pr-2 font-semibold text-slate-600">name</th>
        <th class="text-left py-1 pr-2 font-semibold text-slate-600">parent</th>
        <th class="text-left py-1 pr-2 font-semibold text-slate-600">calibrated</th>
        <th class="text-left py-1 pr-2 font-semibold text-slate-600">bboxes</th>
        <th class="text-left py-1 font-semibold text-slate-600">last scraped</th>
      </tr>
    </thead>
    <tbody id="screens-tbody">__SCREENS_TBODY__</tbody>
  </table>
</details>

<!-- Edges (collapsible) -->
<details class="bg-white rounded-lg shadow-sm ring-1 ring-slate-200 p-4">
  <summary class="font-semibold text-sm text-slate-700 cursor-pointer select-none">Edges <span class="text-slate-400 font-normal">(__EDGES_COUNT__)</span></summary>
  <ul class="mt-3 font-mono text-xs text-slate-700 space-y-0.5 pl-4 list-disc">
    __EDGES_LIST__
  </ul>
</details>

<footer class="text-xs text-slate-400 pt-2 pb-8 text-center">
  <span id="sse-status">connecting…</span>
</footer>

</div>

<script>
(() => {
  const $ = id => document.getElementById(id);
  let lastScreenshotTs = 0;
  let lastSnap = null;

  const STATUS_STYLES = {
    ok:                'bg-emerald-100 text-emerald-800 ring-1 ring-emerald-200',
    partial:           'bg-sky-100 text-sky-800 ring-1 ring-sky-200',
    paused:            'bg-slate-200 text-slate-700 ring-1 ring-slate-300',
    maintenance:       'bg-amber-100 text-amber-900 ring-1 ring-amber-300',
    busy:              'bg-amber-100 text-amber-900 ring-1 ring-amber-300',
    navigation_failed: 'bg-rose-100 text-rose-800 ring-1 ring-rose-200',
    sanity_failed:     'bg-rose-100 text-rose-800 ring-1 ring-rose-200',
    error:             'bg-rose-100 text-rose-800 ring-1 ring-rose-200',
  };

  const fmtAge = s => {
    if (s == null || !isFinite(s) || s < 0) return '—';
    if (s < 60)   return Math.round(s) + 's';
    if (s < 3600) return Math.floor(s/60) + 'm' + Math.round(s%60).toString().padStart(2,'0') + 's';
    return (s/3600).toFixed(1) + 'h';
  };

  const fmtVal = v => {
    if (v === null || v === undefined) return '—';
    if (v === true)  return '●';
    if (v === false) return '○';
    return String(v);
  };

  const valClass = v => {
    if (v === true)  return 'font-mono font-semibold text-emerald-600 text-base leading-none';
    if (v === false) return 'font-mono font-semibold text-rose-600 text-base leading-none';
    return 'font-mono font-semibold text-slate-900';
  };

  function update(snap) {
    lastSnap = snap;

    // Running badge
    const rb = $('running-badge');
    if (snap.cycle_running) {
      rb.classList.remove('hidden');
      $('running-phase').textContent =
        snap.cycle_phase + (snap.cycle_phase_detail ? ' ' + snap.cycle_phase_detail : '');
    } else {
      rb.classList.add('hidden');
    }

    // Maintenance badge + button states
    const inMaint = !!snap.maintenance_mode;
    $('maintenance-badge').classList.toggle('hidden', !inMaint);
    $('btn-start').disabled = !inMaint;
    $('btn-stop').disabled = inMaint;

    // Status badge
    const sb = $('status-badge');
    const s = snap.last_status || '—';
    sb.textContent = s;
    sb.className = 'inline-flex items-center rounded-md px-2 py-0.5 text-xs font-medium ' +
                   (STATUS_STYLES[s] || 'bg-slate-100 text-slate-600');

    // Cycle stats — render in the browser's local TZ. toISOString() returns UTC,
    // which is misleading for a user who reads the timestamp at a glance and
    // compares it with HA / the wall clock. Build the local-time string by hand.
    if (snap.cycle_completed_ts) {
      const d = new Date(snap.cycle_completed_ts * 1000);
      const p = (n) => String(n).padStart(2, '0');
      $('cycle-iso').textContent =
        `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())} ` +
        `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
    }
    $('cycle-age').textContent = snap.cycle_completed_ts
      ? fmtAge((Date.now() / 1000) - snap.cycle_completed_ts) : '—';
    $('cycle-duration').textContent = snap.last_duration_s
      ? snap.last_duration_s.toFixed(1) + 's' : '—';
    $('current-screen').textContent = snap.current_screen || '—';
    $('target-screen').textContent = snap.target_screen ? ' → ' + snap.target_screen : '';

    // Error banner
    const eb = $('error-banner');
    if (snap.last_error) {
      eb.classList.remove('hidden');
      $('error-text').textContent = snap.last_error;
    } else {
      eb.classList.add('hidden');
    }

    // Screenshot — only reload src when ts changed, so the image doesn't flicker
    if (snap.last_screenshot_ts && snap.last_screenshot_ts !== lastScreenshotTs) {
      lastScreenshotTs = snap.last_screenshot_ts;
      $('screenshot').src = '/screenshot.png?t=' + lastScreenshotTs;
      $('screenshot-screen').textContent = snap.last_screenshot_screen || '—';
    }
    if (snap.last_screenshot_ts) {
      $('screenshot-age').textContent =
        fmtAge((Date.now() / 1000) - snap.last_screenshot_ts);
    }

    // Highlight current screen row + stamp per-screen last-scrape age
    const nowS = Date.now() / 1000;
    const perTs = snap.per_screen_ts || {};
    document.querySelectorAll('tr[data-screen]').forEach(tr => {
      const name = tr.dataset.screen;
      const isCurrent = name === snap.current_screen;
      tr.classList.toggle('bg-sky-50', isCurrent);
      tr.classList.toggle('font-semibold', isCurrent);
      const cell = tr.querySelector('[data-last-scraped]');
      if (cell) {
        const ts = perTs[name];
        cell.textContent = ts ? fmtAge(nowS - ts) + ' ago' : '—';
        cell.title = ts ? new Date(ts * 1000).toISOString().replace('T', ' ').slice(0, 19) + ' UTC' : '';
      }
    });

    // Values table: diff-patch in place so scroll position is kept
    const keys = Object.keys(snap.values || {}).sort();
    $('values-count').textContent = '(' + keys.length + ')';
    const tbody = $('values-tbody');
    const existing = new Map(Array.from(tbody.children).map(tr => [tr.dataset.field, tr]));
    for (const [field, tr] of existing) {
      if (!snap.values[field]) tr.remove();
    }
    let prev = null;
    for (const field of keys) {
      const rec = snap.values[field];
      let tr = existing.get(field);
      if (!tr) {
        tr = document.createElement('tr');
        tr.dataset.field = field;
        tr.className = 'border-b border-slate-100';
        tr.innerHTML =
          '<td class="py-1 pr-2 font-mono text-slate-700"></td>' +
          '<td class="py-1 pr-2"></td>' +
          '<td class="py-1 text-slate-500 tabular-nums"></td>';
        if (prev) prev.after(tr); else tbody.prepend(tr);
      }
      const [td0, td1, td2] = tr.children;
      td0.textContent = field;
      td1.innerHTML = '<span class="' + valClass(rec.value) + '">' + fmtVal(rec.value) + '</span>' +
        (rec.unit ? ' <span class="text-slate-400">' + rec.unit + '</span>' : '');
      td2.textContent = fmtAge(rec.age_s);
      prev = tr;
    }
    applyFilter();
  }

  function applyFilter() {
    const q = $('values-filter').value.trim().toLowerCase();
    document.querySelectorAll('#values-tbody tr').forEach(tr => {
      const match = !q || tr.dataset.field.toLowerCase().includes(q);
      tr.classList.toggle('hidden', !match);
    });
  }

  $('values-filter').addEventListener('input', applyFilter);

  async function action(path) {
    const btn = path === '/api/start' ? $('btn-start') : $('btn-stop');
    btn.disabled = true;
    try {
      const r = await fetch(path, { method: 'POST' });
      if (!r.ok) throw new Error('HTTP ' + r.status);
    } catch (e) {
      console.error('action failed', path, e);
      btn.disabled = false;
    }
    // SSE update will re-compute button state — no need to re-enable here.
  }
  $('btn-start').addEventListener('click', () => action('/api/start'));
  $('btn-stop').addEventListener('click',  () => action('/api/stop'));

  function connectSSE() {
    const src = new EventSource('/events');
    src.onopen = () => { $('sse-status').textContent = 'connected · live updates every 2s'; };
    src.onmessage = e => {
      try { update(JSON.parse(e.data)); }
      catch (err) { console.error('SSE parse error', err); }
    };
    src.onerror = () => { $('sse-status').textContent = 'reconnecting…'; };
  }

  // Tick the age-display fields every second without needing a new SSE message.
  setInterval(() => {
    if (!lastSnap) return;
    const nowS = Date.now() / 1000;
    if (lastSnap.cycle_completed_ts) {
      $('cycle-age').textContent = fmtAge(nowS - lastSnap.cycle_completed_ts);
    }
    if (lastSnap.last_screenshot_ts) {
      $('screenshot-age').textContent = fmtAge(nowS - lastSnap.last_screenshot_ts);
    }
    const perTs = lastSnap.per_screen_ts || {};
    document.querySelectorAll('tr[data-screen]').forEach(tr => {
      const cell = tr.querySelector('[data-last-scraped]');
      if (!cell) return;
      const ts = perTs[tr.dataset.screen];
      if (ts) cell.textContent = fmtAge(nowS - ts) + ' ago';
    });
  }, 1000);

  connectSSE();
})();
</script>
</body>
</html>"""


STATIC_DIR = Path(__file__).parent / "static"
SSE_INTERVAL_SECONDS = 2.0  # how often /events pushes a snapshot to connected clients
# Each /events connection runs in its own ThreadingHTTPServer thread, and any
# per-connection state (twisted/jsonlogger artifacts, thread stacks, leaked
# refs) only frees on handler return. Capping connection lifetime bounds the
# memory we can leak per session — the browser's EventSource auto-reconnects
# in ~3s when we close, so the cycle is invisible to the user.
SSE_MAX_CONNECTION_SECONDS = 300.0


def _snapshot_json(snap: dict) -> str:
    """Serialize a Coordinator snapshot for SSE. ValueRecord instances are
    flattened to plain dicts so the client JS doesn't need class shapes.
    bool is serialized as JSON true/false so the UI can badge probe dots."""
    values_out: dict[str, dict] = {}
    for field, rec in snap["values"].items():
        values_out[field] = {
            "value": rec.value,
            "ts_iso": rec.iso(),
            "age_s": round(rec.age_s(), 1),
            "unit": (SENSORS.get(field).unit if SENSORS.get(field) else None),
        }
    out = {k: v for k, v in snap.items() if k != "values"}
    out["values"] = values_out
    return json.dumps(out, default=str)


class _HealthHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # silence default access log
        return

    def _send(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/metrics":
            self._send(200, CONTENT_TYPE_LATEST, generate_latest())
        elif path == "/healthz":
            stale_after = SCRAPE_INTERVAL_SECONDS * 2 + 60
            age = time.time() - get_last_cycle()
            # Healthz must not report unhealthy when the user has explicitly
            # stopped the scraper — maintenance is an intended idle state,
            # not a failure, so k8s probes should stay green.
            ok = age < stale_after or COORD.is_maintenance()
            self._send(200 if ok else 503, "text/plain", f"age={age:.0f}s\n".encode())
        elif path in ("/", "/status"):
            html = render_status_html(COORD.snapshot())
            self._send(200, "text/html; charset=utf-8", html.encode("utf-8"))
        elif path == "/events":
            # Server-Sent Events stream. One persistent connection per client
            # (ThreadingHTTPServer handles concurrency); yields a snapshot
            # every SSE_INTERVAL_SECONDS. Client-side EventSource auto-reconnects
            # on TCP drop, so we don't need retry logic on our side. We also
            # close the connection after SSE_MAX_CONNECTION_SECONDS to bound
            # per-connection memory growth from any leaked thread state.
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")  # disable nginx proxy buffering
            self.end_headers()
            deadline = time.monotonic() + SSE_MAX_CONNECTION_SECONDS
            try:
                while time.monotonic() < deadline:
                    payload = _snapshot_json(COORD.snapshot())
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    time.sleep(SSE_INTERVAL_SECONDS)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass  # client disconnected; just end the handler
            return  # graceful timeout — browser EventSource will reconnect
        elif path.startswith("/static/"):
            # Serve vendored assets (tailwind.js etc). Strict path check keeps
            # the server from reading outside the static/ directory.
            rel = path[len("/static/"):]
            if not rel or "/" in rel or rel.startswith(".") or ".." in rel:
                self._send(400, "text/plain", b"bad path\n")
                return
            fpath = STATIC_DIR / rel
            if not fpath.is_file():
                self._send(404, "text/plain", b"not found\n")
                return
            ctype = "application/javascript" if rel.endswith(".js") else \
                    "text/css" if rel.endswith(".css") else \
                    "application/octet-stream"
            self._send(200, ctype, fpath.read_bytes())
        elif path == "/screenshot.png":
            png = COORD.get_screenshot_png()
            if png is None:
                self._send(404, "text/plain", b"no screenshot yet\n")
            else:
                self._send(200, "image/png", png)
        elif path.startswith("/screenshot/miss/") and path.endswith(".png"):
            # /screenshot/miss/<field>.png — the frame that field last failed to
            # read from. Must precede the /screenshot/<screen> branch, which
            # would otherwise take "miss/<field>" as a screen name.
            field = path[len("/screenshot/miss/"):-len(".png")]
            entry = COORD.get_miss_png(field)
            if entry is None:
                self._send(404, "text/plain",
                           f"no failed read recorded for field={field}\n".encode())
            else:
                png, _ts, _screen = entry
                self._send(200, "image/png", png)
        elif path.startswith("/screenshot/") and path.endswith(".png"):
            # /screenshot/<screen>.png — latest capture of a named screen. Useful
            # for diagnosing per-screen OCR issues without waiting for that
            # screen to be the "last captured" one (the default /screenshot.png
            # only shows whichever screen was visited last in the cycle).
            screen = path[len("/screenshot/"):-len(".png")]
            entry = COORD.get_screen_png(screen)
            if entry is None:
                self._send(404, "text/plain",
                           f"no capture yet for screen={screen}\n".encode())
            else:
                png, _ts = entry
                self._send(200, "image/png", png)
        else:
            self._send(404, "text/plain", b"not found\n")

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/stop":
            COORD.set_maintenance(True)
            event(logging.WARNING, "maintenance_on",
                  "maintenance mode enabled via /api/stop")
            self._send(200, "application/json",
                       b'{"ok":true,"maintenance":true}')
        elif path == "/api/start":
            COORD.set_maintenance(False)
            event(logging.INFO, "maintenance_off",
                  "maintenance mode disabled via /api/start")
            self._send(200, "application/json",
                       b'{"ok":true,"maintenance":false}')
        else:
            self._send(404, "text/plain", b"not found\n")

def start_http_server() -> None:
    # ThreadingHTTPServer is required now that /events holds a long-lived
    # SSE stream per client — a single-threaded HTTPServer would block
    # /metrics and /healthz behind any connected browser.
    srv = ThreadingHTTPServer(("0.0.0.0", METRICS_PORT), _HealthHandler)
    threading.Thread(target=srv.serve_forever, daemon=True, name="http").start()
    event(logging.INFO, "http_started", "HTTP server listening", port=METRICS_PORT)

# =============================================================================
# Cycle
# =============================================================================

@dataclass
class CycleResult:
    status: str  # ok | navigation_failed | busy | sanity_failed | paused
    values: dict[str, object]
    error_image_b64: Optional[str] = None
    error: Optional[str] = None  # short machine tag, e.g. ui_language_not_german


class _NavFail(Exception):
    """Raised inside _capture_and_ocr when a screen can't be reached, so the
    outer caller can route to _handle_nav_fail without returning from deep
    nested control flow."""
    def __init__(self, screen: str):
        self.screen = screen
        super().__init__(f"could not reach {screen}")


# -----------------------------------------------------------------------------
# Runtime hash adoption — why `expected_hash` is a SEED, not a source of truth.
# -----------------------------------------------------------------------------
# The hash fast-path used to be pinned exclusively by the `expected_hash`
# constants below, refreshed by hand via `main.py calibrate`. That design has a
# structural flaw that bit us twice:
#
#   `cmd_calibrate` takes ONE capture, hashes it, and prints a constant to paste
#   into source. Nothing verifies the capture was a settled, representative
#   frame. A single torn/mid-redraw VNC framebuffer therefore becomes a
#   PERMANENT constant, and the only feedback is a WARNING logged on every
#   identification, forever — which reads like "drift" and invites another blind
#   re-paste.
#
# That is exactly what happened. Commit 3b0ddc2 (2026-08-02) "recalibrated"
# auswahlmenue, kundenmenue and betriebsstunden_p3 and in doing so replaced
# three CORRECT constants with three values that match nothing. Evidence
# (2026-08-30): the live pod reports exactly ONE distinct new_hash per screen
# over 6h — zero variance — and each equals the PRE-3b0ddc2 constant. For
# betriebsstunden_p3 and kundenmenue that same value is also reproduced by
# committed screenshots captured in April 2026. So these regions never drifted;
# they are pixel-stable across four months. 3b0ddc2 did not fix drift, it
# manufactured it, and ~14 warnings/cycle have been emitted ever since.
#
# Fix: stop treating a hand-pasted constant as the only truth. `expected_hash`
# seeds a per-screen SET of accepted fingerprints; when the OCR fallback
# positively identifies a screen whose hash is unknown, that hash is adopted
# after N *consecutive identical* observations and the fast path picks it up
# from then on. A torn frame does not repeat identically, so it is never
# adopted — the same "N confirming cycles" idiom the sanity layer already uses
# for delta-exceed. A genuine firmware re-render self-heals in two
# identifications with no human, and adoption is logged ONCE at INFO instead of
# a WARNING every cycle.
HASH_ADOPT_CONFIRMATIONS = 2
# Cap per screen so a genuinely unstable region cannot grow the set without
# bound; oldest adopted entry is evicted (the seed is never evicted).
HASH_ADOPT_MAX = 4

_accepted_hashes: dict[str, list[str]] = {}
_hash_candidate: dict[str, tuple[str, int]] = {}

def accepted_hashes(name: str) -> list[str]:
    """Fingerprints currently accepted for `name` (seed + runtime-adopted)."""
    if name not in _accepted_hashes:
        seed = SCREENS[name].expected_hash
        _accepted_hashes[name] = [seed] if seed else []
    return _accepted_hashes[name]

def _note_hash_candidate(name: str, new_hash: str) -> None:
    """Record an OCR-confirmed hash for `name`; adopt once it repeats.

    Called only after OCR has positively matched the screen, so identity is
    already established by the same authority the fallback path trusts. Two
    guards keep adoption from making recognition WORSE than OCR alone:

      * a hash already accepted for a DIFFERENT screen is never adopted.
        auswahlmenue and kundenmenue share hash_region (85,5,200,30), so
        without this a cross-adoption would make the fast path confidently
        return the wrong screen;
      * adoption requires HASH_ADOPT_CONFIRMATIONS consecutive identical
        observations, so a one-off torn framebuffer is discarded.
    """
    for other, hashes in _accepted_hashes.items():
        if other != name and new_hash in hashes:
            event(logging.DEBUG, "screen_hash_adopt_skipped",
                  "hash already accepted for another screen — not adopting",
                  screen=name, other_screen=other, new_hash=new_hash)
            _hash_candidate.pop(name, None)
            return

    prev, count = _hash_candidate.get(name, ("", 0))
    count = count + 1 if prev == new_hash else 1
    _hash_candidate[name] = (new_hash, count)
    if count < HASH_ADOPT_CONFIRMATIONS:
        return

    hashes = accepted_hashes(name)
    hashes.append(new_hash)
    # Evict oldest ADOPTED entry (index 0 is the seed) once over the cap.
    while len(hashes) > HASH_ADOPT_MAX:
        del hashes[1 if len(hashes) > 1 else 0]
    _hash_candidate.pop(name, None)
    m_screen_hash_adopted.labels(screen=name).inc()
    event(logging.INFO, "screen_hash_adopted",
          "adopted OCR-confirmed hash for screen fast-path",
          screen=name, new_hash=new_hash,
          seed_hash=SCREENS[name].expected_hash,
          confirmations=HASH_ADOPT_CONFIRMATIONS)

class _MaintenanceAbort(Exception):
    """Raised mid-cycle when the user hits Stop on the status page. The outer
    try/finally in run_cycle disconnects VNC immediately, freeing the single
    VNC slot for the user's manual session — the whole point of the Stop
    button is "I need the heater touchscreen now, don't make me wait 30s for
    this cycle to finish."""

def _identify_screen(img: Image.Image) -> Optional[str]:
    """Return the name of the matching known screen, or None.

    Three-stage match:
      0. Overlay — an info-type alert modal, detected by icon shape. Runs
         FIRST because a modal covers the screen underneath, whose fingerprint
         may still match through it (see the comment on the check itself).
      1. Fast path — SHA256 of `hash_region` against the screen's ACCEPTED set
         (the `expected_hash` seed plus any runtime-adopted fingerprints).
         Zero-cost; no longer brittle, because stage 2 can extend the set.
      2. Fallback — OCR `ocr_region` (defaults to `hash_region`) and look for
         `ocr_text` as a case-insensitive substring. Used to be the source of
         the "unknown screen, tapping back" incident: hash had drifted on a
         perfectly-normal screen and we kept blindly tapping back forever.

    When the OCR path matches but the hash is unrecognized, the hash is fed to
    `_note_hash_candidate`, which adopts it after it repeats. Recognition
    therefore self-heals instead of requiring an operator to re-pin constants;
    see the HASH_ADOPT_CONFIRMATIONS block above for the incident history that
    forced this design.
    """
    # Stage 0 — OVERLAY FIRST. An info modal is drawn OVER whatever screen was
    # showing, and on the inset variant the host screen's title bar survives
    # underneath it. Checking the modal last therefore loses: on 2026-08-16 the
    # PELLETSMANGEL dialog was drawn over Saugaustragung, whose title-bar
    # hash_region (220,2,220,28) was still pixel-identical, so the hash fast
    # path matched and returned "saugaustragung" before the modal check ever
    # ran. navigate_to then clicked saugaustragung's back arrow — a coordinate
    # covered by the dialog — 12 times, logged navigate_max_steps rather than
    # navigate_unknown_abort, and stalled for 3.5h with no self-recovery.
    # Whatever is on top of the stack is what we are looking at.
    if "alert_modal" in SCREENS and looks_like_info_modal(img):
        m_screen_ident.labels(screen="alert_modal", via="icon").inc()
        return "alert_modal"
    # Fast path — exact hash
    for name, screen in SCREENS.items():
        if not screen.expected_hash:
            continue
        if region_hash(img, screen.hash_region) in accepted_hashes(name):
            m_screen_ident.labels(screen=name, via="hash").inc()
            return name
    # Fallback — OCR title/distinctive text for screens that opted in.
    for name, screen in SCREENS.items():
        if not screen.ocr_text:
            continue
        region = screen.ocr_region or screen.hash_region
        try:
            text = ocr(img, region, FIELD_TEXT, lang="deu")
        except Exception as e:
            event(logging.DEBUG, "identify_ocr_failed", "OCR attempt failed",
                  screen=name, error=str(e))
            continue
        if screen.ocr_text.lower() in text.lower():
            m_screen_ident.labels(screen=name, via="ocr").inc()
            if screen.expected_hash:
                new_hash = region_hash(img, screen.hash_region)
                if new_hash not in accepted_hashes(name):
                    # Not a WARNING and not an operator action item: the fast
                    # path self-heals via _note_hash_candidate once this hash
                    # repeats. Kept at DEBUG purely for forensics.
                    event(logging.DEBUG, "screen_hash_unrecognized",
                          "OCR matched but hash not yet accepted — pending adoption",
                          screen=name,
                          new_hash=new_hash,
                          seed_hash=screen.expected_hash,
                          ocr_text_seen=text.strip()[:120])
                    _note_hash_candidate(name, new_hash)
            return name
    m_screen_unknown.inc()
    return None

def _shortest_path(start: str, end: str) -> Optional[list[str]]:
    """BFS over forward EDGES + back edges (parent pointers)."""
    if start == end:
        return [start]
    if start not in SCREENS or end not in SCREENS:
        return None
    queue: list[tuple[str, list[str]]] = [(start, [start])]
    visited = {start}
    while queue:
        node, path = queue.pop(0)
        neighbors: list[str] = [dst for (src, dst) in EDGES if src == node]
        parent = SCREENS[node].parent
        if parent:
            neighbors.append(parent)
        for n in neighbors:
            if n in visited:
                continue
            new_path = path + [n]
            if n == end:
                return new_path
            visited.add(n)
            queue.append((n, new_path))
    return None

def _dismiss_xy_for(img: Image.Image, screen: str) -> Optional[tuple[int, int]]:
    """Where to tap to leave `screen` via its back edge.

    Ordinary screens use their static `back_xy`. Alert modals do NOT: the
    dialog's position and its button set vary per variant, so the tap is
    derived from the geometry actually detected in `img`, preferring the
    dialog's own back arrow (pure navigation) over an acknowledge button, and
    returning None rather than clicking an action button that could change
    heater state."""
    if screen != "alert_modal":
        return SCREENS[screen].back_xy
    modal = find_info_modal(img)
    if modal is None:
        # Identified as a modal a moment ago, gone now — treat as no tap.
        return None
    if modal.dismiss_xy is None:
        event(logging.ERROR, "modal_no_safe_dismiss",
              "info modal exposes neither a back arrow nor a single centred OK "
              "button — refusing to click an action button that could change "
              "heater state",
              icon_box=list(modal.icon_box))
        return None
    event(logging.INFO, "modal_dismiss_target", "derived modal dismiss point",
          via=modal.dismiss_via, xy=list(modal.dismiss_xy),
          icon_box=list(modal.icon_box))
    return modal.dismiss_xy


# =============================================================================
# UI-language guard
# =============================================================================
# Incident 2026-10-11..13: the heater touchscreen's UI language flipped away
# from German. Every recogniser in this file keys off German text (header
# hashes, `ocr_text` anchors, the deu OCR model), so the scraper did not fail
# in one place — navigation simply stopped recognising anything, and the cycle
# died as a generic `navigation_failed`, indistinguishable from a jammed modal
# or an offline heater. It was fixed by hand on the touchscreen.
#
# Three separate jobs, kept separate on purpose:
#
#   1. DETECT   classify_ui_language() reads a capture and says german /
#               foreign / suspect / indeterminate. German anchors win ties, so
#               a German screen can never be reported foreign. "foreign" needs
#               a positively-recognised non-German word, not merely the absence
#               of German; mere absence is only ever "suspect" (alert, no click).
#   2. FAIL LOUD  a confirmed foreign UI is an ERROR event, a metric and a
#               retained MQTT state, every cycle until it clears. Nothing is
#               published as a reading: a navigation failure already returns no
#               values, so degraded data cannot leak out of this path.
#   3. REASSERT  optionally walk the touchscreen's language-selection path back
#               to German. NO CLICK PATH IS SHIPPED. The path through the
#               heater's menus has not been captured anywhere in this repo (no
#               settings screen fixture, no edge to one), and guessing taps on
#               a physical boiler is exactly what this guard exists to avoid.
#               The path is therefore operator-supplied data
#               (UI_LANGUAGE_REASSERT_STEPS) and the machinery refuses to run
#               without one. See _reassert_ui_language() for the safety rails.
UI_LANGUAGE_FOREIGN_CONFIRMATIONS = int(env("UI_LANGUAGE_FOREIGN_CONFIRMATIONS", "3"))
UI_LANGUAGE_SUSPECT_CONFIRMATIONS = int(env("UI_LANGUAGE_SUSPECT_CONFIRMATIONS", "5"))
# off     — detect + alert only
# dry-run — as above, and log what a reassert WOULD do; never clicks (default)
# on      — click the configured path, bounded as described below
UI_LANGUAGE_REASSERT_MODE = env("UI_LANGUAGE_REASSERT", "dry-run").strip().lower()
# Hard ceiling: the env knob can lower this, never raise it above 2.
UI_LANGUAGE_REASSERT_HARD_MAX_ATTEMPTS = 2
UI_LANGUAGE_REASSERT_MAX_ATTEMPTS = max(
    0, min(int(env("UI_LANGUAGE_REASSERT_MAX_ATTEMPTS", "2")), UI_LANGUAGE_REASSERT_HARD_MAX_ATTEMPTS))
# Minimum spacing between attempts, so two attempts can never be back-to-back
# clicks and a crash-looping pod cannot burn the budget in a minute.
UI_LANGUAGE_REASSERT_MIN_INTERVAL_SECONDS = float(env("UI_LANGUAGE_REASSERT_MIN_INTERVAL_SECONDS", "600"))
UI_LANGUAGE_REASSERT_STEPS_RAW = env("UI_LANGUAGE_REASSERT_STEPS", "")
UI_LANGUAGE_STATE_FILE = Path(env(
    "UI_LANGUAGE_STATE_FILE",
    str(Path(tempfile.gettempdir()) / "solarfocus-ui-language-episode.json")))

SCREEN_WIDTH, SCREEN_HEIGHT = 640, 480

# Bands OCR'd to classify a frame: the title bar (right of the back arrow), and
# the body. Text is read with the German model — it is Latin-script, so English
# words still come through; no extra tesseract language pack is needed.
LANG_PROBE_BANDS = ((85, 2, 555, 36), (0, 60, 640, 380))

# Whole-word matches on German vocabulary taken from the labels this scraper
# already depends on. Matched as substrings (compound words), lower-cased.
GERMAN_ANCHORS: tuple[str, ...] = (
    "auswahl", "kunden", "betriebsstunden", "saugaustragung", "saugzug", "kessel",
    "heizkreis", "trinkwasser", "warmwasser", "fussboden", "fußboden", "vorlauf",
    "puffer", "anforderung", "pelletsbetrieb", "wartung", "sauerstoff", "zündung",
    "absenk", "schnecke", "ascheaustrag", "lagerraum", "sollwert",
)
# NOT verified against a real English UI capture — none exists in this repo.
# These are the English words the manufacturer's translations plausibly use;
# whole-word matching only. Deliberately excludes words that are also German or
# survive OCR of a German umlaut ("menu" vs "menü", "status", "service",
# "pellets"). Extend from a real capture the next time the UI flips.
FOREIGN_ANCHORS: tuple[str, ...] = (
    "selection", "customer", "boiler", "operating", "hours", "heating", "circuit",
    "water", "tank", "suction", "buffer", "temperature", "setpoint", "mixer",
    "cleaning", "ignition", "storage", "counter", "probe", "language",
)
LANG_GERMAN, LANG_FOREIGN, LANG_SUSPECT, LANG_INDETERMINATE = (
    "german", "foreign", "suspect", "indeterminate")

def _lang_words(text: str) -> list[str]:
    return re.findall(r"[a-zäöüß]+", text.lower())

def classify_ui_language(img: Image.Image) -> str:
    """Classify the UI language of one capture.

    german        — at least one German anchor present (always wins).
    foreign       — no German anchor, >=1 whole-word FOREIGN_ANCHORS match.
    suspect       — no German anchor, no foreign anchor, but a substantial amount
                    of readable text: it is *something* other than the German UI,
                    just not a language we can name. Alerts; never triggers clicks.
    indeterminate — little or no text (blank/torn frame, icon-only screen).

    Info modals are NOT classified here — callers handle them first, since their
    German body text is irrelevant to the UI language setting.
    """
    chunks: list[str] = []
    for band in LANG_PROBE_BANDS:
        try:
            chunks.append(ocr(img, band, FIELD_PARAGRAPH, lang="deu"))
        except Exception as e:
            event(logging.DEBUG, "ui_language_ocr_failed", "OCR failed", error=str(e))
    text = " ".join(chunks).lower()
    if any(a in text for a in GERMAN_ANCHORS):
        return LANG_GERMAN
    words = _lang_words(text)
    if any(w in FOREIGN_ANCHORS for w in words):
        return LANG_FOREIGN
    if sum(len(w) for w in words if len(w) >= 4) >= 24:
        return LANG_SUSPECT
    return LANG_INDETERMINATE

m_ui_lang_ok = Gauge(
    "solarfocus_scraper_ui_language_german",
    "1 if the last language evidence was German, 0 if a non-German UI is confirmed "
    "(unset until the first evidence)")
m_ui_lang_state = Gauge(
    "solarfocus_scraper_ui_language_state",
    "One-hot UI-language state: german | foreign | suspect | reassert_halted",
    ["state"])
m_ui_lang_frames = Counter(
    "solarfocus_scraper_ui_language_frames_total",
    "Frames classified by the UI-language detector", ["klass"])
m_ui_lang_reassert = Counter(
    "solarfocus_scraper_ui_language_reassert_total",
    "UI-language reassert outcomes: not_configured | invalid_config | dry_run | disabled | "
    "throttled | aborted_not_on_main | aborted_anchor | attempted | recovered | not_recovered | halted",
    ["result"])
for _s in ("german", "foreign", "suspect", "reassert_halted"):
    m_ui_lang_state.labels(state=_s).set(0)

class UiLanguageTracker:
    """Consecutive-evidence counter shared by navigate_to and the nav-fail hook.

    Same idiom as the sanity layer's delta breaker: one odd frame proves
    nothing; N consecutive agreeing frames do, and any German frame resets."""
    def __init__(self) -> None:
        self.foreign = 0
        self.suspect = 0
        self.last = None  # type: Optional[str]

    def note(self, klass: str) -> None:
        m_ui_lang_frames.labels(klass=klass).inc()
        if klass == LANG_GERMAN:
            self.foreign = self.suspect = 0
            m_ui_lang_ok.set(1)
            self._one_hot("german")
            _episode_reset_on_german()
        elif klass == LANG_FOREIGN:
            self.foreign += 1
        elif klass == LANG_SUSPECT:
            self.suspect += 1
        # indeterminate: neither confirms nor clears anything.
        self.last = klass

    @property
    def confirmed_foreign(self) -> bool:
        return self.foreign >= UI_LANGUAGE_FOREIGN_CONFIRMATIONS

    @property
    def confirmed_suspect(self) -> bool:
        return (not self.confirmed_foreign
                and self.suspect + self.foreign >= UI_LANGUAGE_SUSPECT_CONFIRMATIONS)

    @staticmethod
    def _one_hot(state: str) -> None:
        for s in ("german", "foreign", "suspect"):
            m_ui_lang_state.labels(state=s).set(1 if s == state else 0)

LANG_TRACKER = UiLanguageTracker()

# --- reassert episode budget (persisted, so a pod restart cannot reset it) ---
def _episode_load() -> dict:
    try:
        d = json.loads(UI_LANGUAGE_STATE_FILE.read_text())
        return {"attempts": int(d.get("attempts", 0)), "last_ts": float(d.get("last_ts", 0.0)),
                "halted": bool(d.get("halted", False))}
    except (OSError, ValueError, TypeError):
        return {"attempts": 0, "last_ts": 0.0, "halted": False}

def _episode_save(ep: dict) -> bool:
    try:
        UI_LANGUAGE_STATE_FILE.write_text(json.dumps(ep))
        return True
    except OSError as e:
        event(logging.ERROR, "ui_language_state_unwritable",
              "cannot persist the reassert budget — refusing to click without it",
              path=str(UI_LANGUAGE_STATE_FILE), error=str(e))
        return False

def _episode_reset_on_german() -> None:
    """A verified German frame ends the episode and restores the click budget."""
    ep = _episode_load()
    if ep["attempts"] or ep["halted"]:
        event(logging.INFO, "ui_language_episode_cleared",
              "German UI observed — language episode closed, reassert budget restored",
              previous_attempts=ep["attempts"], was_halted=ep["halted"])
        _episode_save({"attempts": 0, "last_ts": 0.0, "halted": False})
    m_ui_lang_state.labels(state="reassert_halted").set(0)

@dataclass
class LangStep:
    xy: tuple[int, int]
    anchor_region: tuple[int, int, int, int]
    anchor_any: tuple[str, ...]
    anchor_hash: tuple[str, ...]
    label: str

def load_reassert_steps(raw: str) -> tuple[Optional[list[LangStep]], str]:
    """Parse + validate UI_LANGUAGE_REASSERT_STEPS (JSON list).

    Returns (steps, reason). steps=None with reason 'not_configured' when empty,
    'invalid_config' when anything is off. Validation is strict because a bad
    coordinate here is a click on a physical boiler: every step needs an
    in-screen tap point, an in-screen anchor region, and at least one anchor
    (OCR words and/or region hashes) to verify BEFORE the click."""
    if not raw.strip():
        return None, "not_configured"
    try:
        data = json.loads(raw)
        if not isinstance(data, list) or not data:
            return None, "invalid_config"
        steps: list[LangStep] = []
        for d in data:
            x, y = (int(v) for v in d["xy"])
            ax, ay, aw, ah = (int(v) for v in d["anchor_region"])
            any_ = tuple(str(s).lower() for s in d.get("anchor_any", []))
            hashes = tuple(str(s).lower() for s in d.get("anchor_hash", []))
            if not (0 <= x < SCREEN_WIDTH and 0 <= y < SCREEN_HEIGHT):
                return None, "invalid_config"
            if not (aw > 0 and ah > 0 and ax >= 0 and ay >= 0
                    and ax + aw <= SCREEN_WIDTH and ay + ah <= SCREEN_HEIGHT):
                return None, "invalid_config"
            if not any_ and not hashes:
                return None, "invalid_config"
            steps.append(LangStep((x, y), (ax, ay, aw, ah), any_, hashes,
                                  str(d.get("label", f"step{len(steps)}"))))
        return steps, "ok"
    except (KeyError, ValueError, TypeError):
        return None, "invalid_config"

def _anchor_ok(img: Image.Image, step: LangStep) -> bool:
    if step.anchor_hash and region_hash(img, step.anchor_region) in step.anchor_hash:
        return True
    if step.anchor_any:
        try:
            text = ocr(img, step.anchor_region, FIELD_TEXT, lang="deu").lower()
        except Exception:
            return False
        return any(a in text for a in step.anchor_any)
    return False

def _reassert_ui_language(client, steps_raw: Optional[str] = None,
                          mode: Optional[str] = None) -> str:
    """Try to drive the touchscreen back to German. Returns the outcome label.

    Rails, all of which must hold before any click:
      * mode is 'on' (default is dry-run) and a validated path is configured;
      * the episode budget (<= 2 attempts, persisted) is not spent or halted,
        and the last attempt was >= MIN_INTERVAL ago;
      * the attempt is persisted BEFORE the first click, so a crash mid-walk
        still counts;
      * we start from `main` (language-independent version-string hash);
      * every single click is preceded by a fresh capture that must match that
        step's anchor — mismatch aborts the attempt with zero further clicks;
      * after the path, success is judged by re-OCR: navigate_to(auswahlmenue)
        only returns True if the German header is actually recognised.
    After max attempts without recovery: halted, loud, no more clicks until a
    German frame is observed (which can only come from an operator fix)."""
    mode = UI_LANGUAGE_REASSERT_MODE if mode is None else mode
    steps, reason = load_reassert_steps(
        UI_LANGUAGE_REASSERT_STEPS_RAW if steps_raw is None else steps_raw)
    if mode == "off":
        m_ui_lang_reassert.labels(result="disabled").inc()
        return "disabled"
    if steps is None:
        m_ui_lang_reassert.labels(result=reason).inc()
        event(logging.ERROR, "ui_language_reassert_unavailable",
              "UI language is not German and no usable reassert path is configured — "
              "operator must switch the language on the touchscreen",
              reason=reason)
        return reason
    ep = _episode_load()
    if ep["halted"] or ep["attempts"] >= UI_LANGUAGE_REASSERT_MAX_ATTEMPTS:
        ep["halted"] = True
        _episode_save(ep)
        m_ui_lang_state.labels(state="reassert_halted").set(1)
        m_ui_lang_reassert.labels(result="halted").inc()
        event(logging.ERROR, "ui_language_reassert_halted",
              "language reassert budget spent — NOT clicking again; operator must fix "
              "the language on the touchscreen",
              attempts=ep["attempts"])
        return "halted"
    if mode != "on":
        m_ui_lang_reassert.labels(result="dry_run").inc()
        event(logging.WARNING, "ui_language_reassert_dry_run",
              "dry-run: would reassert German via the configured path (no clicks sent)",
              steps=[{"label": s.label, "xy": list(s.xy)} for s in steps],
              attempts_used=ep["attempts"])
        return "dry_run"
    if time.time() - ep["last_ts"] < UI_LANGUAGE_REASSERT_MIN_INTERVAL_SECONDS:
        m_ui_lang_reassert.labels(result="throttled").inc()
        return "throttled"

    ep = {"attempts": ep["attempts"] + 1, "last_ts": time.time(), "halted": False}
    if not _episode_save(ep):           # no persisted budget -> no clicks
        return "aborted_no_state"
    m_ui_lang_reassert.labels(result="attempted").inc()
    event(logging.WARNING, "ui_language_reassert_attempt",
          "attempting to restore German UI", attempt=ep["attempts"],
          of=UI_LANGUAGE_REASSERT_MAX_ATTEMPTS)

    if not navigate_to(client, "main"):
        m_ui_lang_reassert.labels(result="aborted_not_on_main").inc()
        event(logging.ERROR, "ui_language_reassert_aborted",
              "could not reach main before the language path — no language clicks sent")
        return "aborted_not_on_main"
    for i, step in enumerate(steps):
        img = vnc_capture(client)
        if not _anchor_ok(img, step):
            m_ui_lang_reassert.labels(result="aborted_anchor").inc()
            event(logging.ERROR, "ui_language_reassert_aborted",
                  "anchor check failed before click — aborting attempt, no further clicks",
                  step=i, label=step.label, xy=list(step.xy))
            return "aborted_anchor"
        event(logging.WARNING, "ui_language_reassert_click", "language path click",
              step=i, label=step.label, xy=list(step.xy))
        vnc_click(client, *step.xy)
        time.sleep(CLICK_DELAY_SECONDS)
    # Verification by re-OCR: only a recognised German header counts.
    recovered = navigate_to(client, "auswahlmenue")
    if recovered:
        m_ui_lang_reassert.labels(result="recovered").inc()
        event(logging.WARNING, "ui_language_reassert_recovered",
              "German UI verified by re-OCR", attempt=ep["attempts"])
        LANG_TRACKER.note(LANG_GERMAN)
        return "recovered"
    m_ui_lang_reassert.labels(result="not_recovered").inc()
    event(logging.ERROR, "ui_language_reassert_not_recovered",
          "language path completed but German header not recognised",
          attempt=ep["attempts"], of=UI_LANGUAGE_REASSERT_MAX_ATTEMPTS)
    if ep["attempts"] >= UI_LANGUAGE_REASSERT_MAX_ATTEMPTS:
        ep["halted"] = True
        _episode_save(ep)
        m_ui_lang_state.labels(state="reassert_halted").set(1)
        m_ui_lang_reassert.labels(result="halted").inc()
        event(logging.ERROR, "ui_language_reassert_halted",
              "language reassert failed twice — HARD STOP, no more clicks",
              attempts=ep["attempts"])
        return "halted"
    return "not_recovered"

_ui_lang_published: Optional[str] = None

def _publish_ui_language(broker: Optional[MqttBroker], dry_run: bool, state: str) -> None:
    """Retained `<prefix>/scraper/ui_language`: german | non_german | suspect |
    reassert_halted. Published on change only, so a healthy scraper adds no
    steady traffic."""
    global _ui_lang_published
    if not broker or dry_run or state == _ui_lang_published:
        return
    broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/ui_language", state, retain=True)
    _ui_lang_published = state

def ui_language_after_cycle_ok(broker: Optional[MqttBroker], dry_run: bool) -> None:
    """A cycle that navigated every screen by its German anchors proves German."""
    _publish_ui_language(broker, dry_run, "german")

def ui_language_after_nav_fail(client, broker: Optional[MqttBroker], dry_run: bool) -> Optional[str]:
    """Called from the nav-fail path. Raises the alarm and (if configured) tries
    to reassert. Returns a short tag for the cycle error text, or None when the
    language is not implicated."""
    t = LANG_TRACKER
    tag: Optional[str] = None
    if t.confirmed_foreign:
        m_ui_lang_ok.set(0)
        t._one_hot("foreign")
        tag = "ui_language_not_german"
        event(logging.ERROR, "ui_language_not_german",
              "heater UI language is not German — OCR anchors cannot match; no readings "
              "are being published", foreign_frames=t.foreign)
    elif t.confirmed_suspect:
        t._one_hot("suspect")
        tag = "ui_language_suspect"
        event(logging.ERROR, "ui_language_suspect",
              "screens carry readable text but no German anchors — UI language may have "
              "changed (language not recognised, no reassert will be attempted)",
              frames=t.suspect + t.foreign)
    if tag:
        _publish_ui_language(broker, dry_run,
                             "non_german" if tag == "ui_language_not_german" else "suspect")
    if tag == "ui_language_not_german":
        try:
            result = _reassert_ui_language(client)
        except Exception as e:     # never let the guard break the nav-fail path
            result = f"error:{e}"
            event(logging.ERROR, "ui_language_reassert_error", "reassert raised", error=str(e))
        if result == "halted":
            _publish_ui_language(broker, dry_run, "reassert_halted")
        elif result == "recovered":
            _publish_ui_language(broker, dry_run, "german")
    return tag


def navigate_to(client, target: str, max_steps: int = 12) -> bool:
    """Drive VNC clicks until `_identify_screen()` returns `target`.

    Loop: detect current → BFS to target → click first edge → repeat.

    Unknown-screen recovery (identify returned None):
      - streak < 3: simple tap of BACK_ARROW_XY (covers most in-flow
        transitional states where a redraw is in progress).
      - streak == 3: escape-hatch — tap (5,5) + BACK_ARROW_XY + 2s wait.
        A few heater screens render the back arrow outside the default
        bbox, or have overlay widgets covering it; the corner-tap clears
        most of those.
      - streak >= 5: abort the cycle cleanly rather than flailing
        forever. Before this, navigate_to could eat a cycle indefinitely
        tapping back on a screen its templates had no word for.

    Stuck-screen guard (identify keeps returning the SAME known screen):
      the clicks are landing on inert pixels. This is a different failure from
      "unknown screen" — recognition is working, the geometry is wrong — and it
      is the modal-agnostic net for the whole class: on 2026-08-16 an inset
      modal made the walker re-identify `saugaustragung` 12 times in a row
      while tapping a back arrow the dialog covered, and the only trace was a
      generic navigate_max_steps. After NAV_STUCK_THRESHOLD identical
      identifications we abort with `navigate_stuck_screen` naming the screen,
      so the next occurrence is diagnosable from logs alone.
    """
    if target not in SCREENS:
        event(logging.ERROR, "navigate_unknown_target", "no such screen", target=target)
        return False
    unknown_streak = 0
    same_screen: Optional[str] = None
    same_streak = 0
    for step in range(max_steps):
        img = vnc_capture(client)
        current = _identify_screen(img)
        if current == target:
            event(logging.DEBUG, "navigate_reached", "at target", target=target, steps=step)
            return True
        if current is None:
            # An unrecognised frame is the one place a UI-language flip shows
            # up: classify it so the nav-fail hook can tell "language changed"
            # from "jammed modal / offline heater".
            LANG_TRACKER.note(classify_ui_language(img))
            # Something changed (we can no longer name it), so the stuck-screen
            # streak is broken — don't let unknowns accumulate into it.
            same_screen, same_streak = None, 0
            unknown_streak += 1
            if unknown_streak >= 5:
                m_nav_abort.inc()
                event(logging.ERROR, "navigate_unknown_abort",
                      "5 consecutive unknowns — aborting before we drift further",
                      step=step, target=target)
                return False
            if unknown_streak == 3:
                m_nav_escape.inc()
                event(logging.WARNING, "navigate_escape",
                      "3 consecutive unknowns — trying escape hatch (corner + back)",
                      step=step, target=target)
                vnc_click(client, 5, 5)
                time.sleep(CLICK_DELAY_SECONDS)
                vnc_click(client, *BACK_ARROW_XY)
                time.sleep(2.0)
                continue
            event(logging.INFO, "navigate_unknown_screen",
                  "unknown screen, tapping back",
                  step=step, target=target, streak=unknown_streak)
            vnc_click(client, *BACK_ARROW_XY)
            time.sleep(CLICK_DELAY_SECONDS)
            continue
        # Identified a known screen — reset the unknown streak.
        unknown_streak = 0
        # Any screen recognised via its German header/label is German evidence.
        # `main` is excluded (identified by a version string, language-neutral)
        # and so is the modal (its text says nothing about the UI language).
        if current not in ("main", "alert_modal"):
            LANG_TRACKER.note(LANG_GERMAN)
        # Stuck-screen guard: same known screen again despite having clicked.
        if current == same_screen:
            same_streak += 1
        else:
            same_screen, same_streak = current, 1
        if same_streak >= NAV_STUCK_THRESHOLD:
            m_nav_stuck.labels(screen=current).inc()
            event(logging.ERROR, "navigate_stuck_screen",
                  "identified screen unchanged across consecutive clicks — taps "
                  "are landing on inert pixels (overlay covering the control?)",
                  screen=current, target=target, step=step,
                  ineffective_clicks=same_streak - 1)
            return False
        path = _shortest_path(current, target)
        if not path or len(path) < 2:
            event(logging.ERROR, "navigate_no_path", "no route",
                  from_=current, to=target)
            return False
        next_screen = path[1]
        if (current, next_screen) in EDGES:
            xy = EDGES[(current, next_screen)]
            edge = "forward"
        elif SCREENS[current].parent == next_screen:
            back_xy = _dismiss_xy_for(img, current)
            if back_xy is None:
                event(logging.ERROR, "navigate_no_safe_back",
                      "no safe back/dismiss tap for this screen",
                      from_=current, to=next_screen)
                return False
            xy = back_xy
            edge = "back"
        else:
            event(logging.ERROR, "navigate_no_edge", "neither forward nor back edge",
                  from_=current, to=next_screen)
            return False
        event(logging.DEBUG, "navigate_step", "click",
              from_=current, to=next_screen, edge=edge, xy=list(xy))
        vnc_click(client, *xy)
        time.sleep(CLICK_DELAY_SECONDS)
    event(logging.ERROR, "navigate_max_steps", "exhausted steps", target=target)
    return False

# Fields that display exactly one decimal and whose physical range sits far
# below ten times its upper bound, so a whole-number read ABOVE the bound can
# only be the decimal point dropped.
#
# restsauerstoffgehalt: residual O2, displayed "7.4 %", physically <= 21 %,
# bounded (0, 25). During burns OCR regularly drops the point — 74, 78, 90, 91,
# 98 observed (29 rejections in 14 days to 2026-09-24). Bounds rejected every
# one and the value was discarded, so HA kept showing the standby 21 % through
# the burn and "the boiler is not burning" read far more often than true.
#
# Only values ABOVE the bound are touched, so an in-range reading — including
# the standby 21 — is never reinterpreted. The repaired value still goes
# through the full sanity pipeline (a 21 -> 7.4 step still has to clear the
# delta gate), so this recovers readings; it does not bypass any check.
DROPPED_DECIMAL_ONE_PLACE: frozenset[str] = frozenset({"restsauerstoffgehalt"})


def _repair_dropped_decimal(field: str, parsed: object) -> object:
    """Restore a single dropped decimal point on a one-decimal field when, and
    only when, the whole-number read is impossible and its tenth is not."""
    if field not in DROPPED_DECIMAL_ONE_PLACE or isinstance(parsed, bool):
        return parsed
    if not isinstance(parsed, (int, float)) or parsed != int(parsed):
        return parsed
    lo, hi = SANITY_BOUNDS[field]
    if hi < parsed <= hi * 10 and lo <= parsed / 10 <= hi:
        repaired = round(parsed / 10, 1)
        event(logging.INFO, "dropped_decimal_repaired",
              "one-decimal field read without its point — restoring it",
              field=field, raw=parsed, value=repaired)
        return repaired
    return parsed


def _ocr_all(img_by_screen: dict[str, Image.Image]) -> dict[str, object]:
    out: dict[str, object] = {}
    for field, spec in BBOXES.items():
        img = img_by_screen.get(spec.screen)
        if img is None:
            event(logging.WARNING, "ocr_result", "no image for screen", field=field, screen=spec.screen)
            continue
        if spec.engine == "template":
            raw = ocr_digits_template(img, spec.bbox)
        else:
            raw = ocr(img, spec.bbox, spec.config, invert=spec.invert, lcd=spec.lcd)
        whole = COUNTER_DISPLAY_DECIMALS.get(field) == 0
        parsed = _repair_dropped_decimal(field, parse_value(raw, spec.kind, whole))
        if field in COUNTER_SINCE_FIELDS.values():
            parsed = _normalise_date_text(raw)
        out[field] = parsed
        if parsed is None:
            COORD.record_miss(field, spec.screen)
        event(logging.DEBUG, "ocr_result", "ocr value",
              field=field, engine=spec.engine, raw=raw, parsed=parsed)
    main_img = img_by_screen.get("main")
    if main_img is not None:
        # Deliberately not in BBOXES: an unconditional OCR of this band would
        # publish chrome noise whenever there is no alarm. See alarm_banner_text.
        out["alarm_banner"] = alarm_banner_text(main_img) or ALARM_BANNER_NONE
    if FILL_BAR_REGION is not None:
        if main_img is not None:
            out["fill_level_percent"] = fill_level_percent(main_img)
    saug_img = img_by_screen.get("saugaustragung")
    if saug_img is not None:
        out["saugaustragung_mode"] = saugaustragung_mode(saug_img)
    probe_img = img_by_screen.get("automatische_saugsondenumschalteinheit")
    if probe_img is not None:
        for i, region in PROBE_DOT_REGIONS.items():
            out[f"pellet_probe_{i}_full"] = probe_dot_state(probe_img, region)
    return out

def _handle_alert_modal(client, broker: Optional[MqttBroker], dry_run: bool,
                        max_dismissals: int = 3) -> list[dict]:
    """If the heater is displaying an alert modal, OCR the title+body, publish to
    MQTT, click OK to dismiss, and repeat — some alerts can stack (e.g. two
    maintenance reminders). Returns a list of {title, body, ts_iso} dicts, one
    per dismissal, empty if no alerts were present.
    """
    seen: list[dict] = []
    for _ in range(max_dismissals):
        img = vnc_capture(client)
        if _identify_screen(img) != "alert_modal":
            break
        title = ocr(img, ALERT_TITLE_BBOX, FIELD_TEXT, invert=True).strip()
        body = ocr(img, ALERT_BODY_BBOX, FIELD_PARAGRAPH, lang="deu").strip()
        alert = {
            "title": title,
            "body": body,
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        seen.append(alert)
        event(logging.WARNING, "alert_detected", "heater alert modal",
              title=title, body=body[:120])
        if broker and not dry_run:
            broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/active", "on", retain=True)
            broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/title", title, retain=True)
            broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/body", body, retain=True)
            broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/last_seen", alert["ts"], retain=True)
        # Dismiss via the dialog's own geometry — its back arrow when it has
        # one, else a single centred OK button. Never an action button: an
        # alarm dialog's bottom-right button is the acknowledge ("quittieren")
        # control, which releases the boiler to retry the reported fault.
        # Acknowledging is a human decision, exposed as an explicit Home
        # Assistant button, never taken autonomously here.
        xy = _dismiss_xy_for(img, "alert_modal")
        if xy is None:
            event(logging.ERROR, "alert_not_dismissable",
                  "alert modal has no safe dismiss target — leaving it up",
                  title=title)
            break
        # ALERT LIFECYCLE — alert/active tracks the CONDITION, not one dialog.
        #
        # Seeing an alert resets the absent-streak, so a condition the heater
        # keeps re-raising holds alert/active on indefinitely without flapping.
        # Absence is only acted on after ALERT_CLEAR_CONFIRM_CYCLES consecutive
        # alert-free cycles (see run_cycle), so one missed detection cannot
        # toggle the sensor off and back on.
        if broker and not dry_run:
            broker.note_alert_seen()
        vnc_click(client, *xy)
        time.sleep(CLICK_DELAY_SECONDS)
    return seen


def _maybe_press_lagerraum_befuellt(client, broker: Optional[MqttBroker],
                                    dry_run: bool, img: Image.Image) -> None:
    """Press "Lagerraum befüllt", but only if a human asked and the panel agrees.

    Called with the probe screen already captured and on screen. This is the
    only place the scraper clicks a control that changes heater state, and it
    does so exclusively on an explicit Home Assistant button press.

    The guard: refuse when every probe still reads empty. Telling the boiler the
    store is full when it is not is the one genuinely damaging thing this button
    can do — it would send the auger back into an empty room, which is how alarm
    14 ("max. Saugzeit erreicht") is raised in the first place. If the operator
    has really just refilled, at least one probe reads full and the press goes
    through; if none do, they almost certainly pressed the button before the
    delivery, and the refusal (published to the result topic) tells them so.
    """
    if not broker or not broker.take_pending_command("lagerraum_befuellt"):
        return
    states = [probe_dot_state(img, region) for region in PROBE_DOT_REGIONS.values()]
    known = [st for st in states if st is not None]
    if known and not any(known):
        detail = (f"all {len(known)} probes still read empty — refusing to tell "
                  f"the boiler the store is full")
        event(logging.WARNING, "lagerraum_befuellt_refused", detail)
        broker.publish_command_result("lagerraum_befuellt", False, detail)
        return
    if dry_run:
        broker.publish_command_result("lagerraum_befuellt", False, "dry run")
        return
    x, y = LAGERRAUM_BEFUELLT_XY
    event(logging.WARNING, "lagerraum_befuellt_pressed",
          "pressing 'Lagerraum befüllt' on operator command",
          xy=[x, y], probes_full=sum(1 for st in known if st), probes_known=len(known))
    vnc_click(client, x, y)
    time.sleep(CLICK_DELAY_SECONDS)
    broker.publish_command_result(
        "lagerraum_befuellt", True,
        f"pressed at {datetime.now(timezone.utc).isoformat(timespec='seconds')}")


def _reconcile_alert_state(broker: Optional[MqttBroker], dry_run: bool,
                           alerts: list[dict], banner: object) -> None:
    """Decide what `alert/active` should say, given BOTH fault surfaces.

    The heater reports a fault two independent ways, and only reading one of
    them is what let alarm 14 go unnoticed for six hours on 2026-09-06:

      - a DIALOG, handled by _handle_alert_modal. Transient: it pops when the
        fault fires and is gone once anyone (including us) backs out of it.
      - the red header BANNER on `main`. Persists for as long as the fault does.

    So "no dialog this cycle" is not the same as "no alarm", and the old code
    treated it as such. A banner therefore holds `alert/active` on and refreshes
    the title, and only the absence of BOTH surfaces starts the clear countdown.

    The ALERT_CLEAR_CONFIRM_CYCLES streak is preserved unchanged: one missed
    detection still cannot flap the sensor off and back on.
    """
    if not broker or dry_run:
        return
    if alerts:
        # _handle_alert_modal already published title/body and reset the streak.
        return
    if banner and banner != ALARM_BANNER_NONE:
        broker.note_alert_seen()
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/active", "on", retain=True)
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/title", str(banner), retain=True)
        # No body: the banner is the whole message. Publishing empty rather
        # than leaving a previous dialog's body attached to a different alarm.
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/body", "", retain=True)
        return
    # Neither surface shows anything. Only clear once the absence has repeated,
    # so a single missed detection cannot flap the sensor. Title and body are
    # cleared with the flag — a retained title against active=off reads as a
    # live alert in HA and was its own small lie.
    streak = broker.note_alert_absent()
    if streak == ALERT_CLEAR_CONFIRM_CYCLES:
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/active", "off", retain=True)
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/title", "", retain=True)
        broker.publish(f"{MQTT_TOPIC_PREFIX}/alert/body", "", retain=True)
        event(logging.INFO, "alert_cleared",
              "no alert dialog and no header banner for %d consecutive cycles "
              "— clearing" % ALERT_CLEAR_CONFIRM_CYCLES,
              confirm_cycles=ALERT_CLEAR_CONFIRM_CYCLES)


def _sanity_check(values: dict[str, object], broker: Optional[MqttBroker],
                  allow_delta_override: bool = False) -> dict[str, str]:
    """Return a dict of {field: reject_reason} — empty if all values passed.

    Four layers per field:
      1. Static bounds (SANITY_BOUNDS) — physical range.
      2. Counter decimal repair (COUNTER_SCALE_FACTORS) — an hour meter read a
         power of ten too large is rewritten in `values`, not rejected.
      3. Counter monotonicity (COUNTER_FIELDS) — hour meters never decrease.
      4. Delta check (MAX_DELTA_PER_CYCLE) — plausible change between cycles.
         Skipped when no prior value is known. A counter exceeding
         COUNTER_IMPLAUSIBLE_RATIO x its baseline is rejected here without
         becoming confirmable.

    Layer 2 MUTATES `values` in place — it is the one layer that corrects a
    reading rather than judging it.

    `allow_delta_override=True` enables the deadlock-breaker on TWO paths:
      - Delta-exceed: persistent out-of-delta reads get counted in
        _DELTA_CONFIRM and accepted after DELTA_CONFIRM_THRESHOLD matching
        cycles.
      - Counter-decreased: persistent below-baseline reads get counted in
        _DECREASE_CONFIRM and accepted on the same threshold. This recovers
        from OCR-inflated retained baselines that would otherwise pin the
        counter forever (the monotonicity guard refuses any lower value).
    Only set True on the retry pass of run_cycle so we count once per cycle,
    not once per sanity call.

    Every field is checked in one pass; run_cycle publishes the accepted
    fields and holds back only the rejected ones.
    """
    rejected: dict[str, str] = {}
    for field, val in values.items():
        if val is None:
            continue
        # Skip numeric checks for bool values (isinstance(True, int) is True
        # in Python, so without this guard a probe's True/False would collide
        # with any future SANITY_BOUNDS/COUNTER_FIELDS/MAX_DELTA entry on the
        # same field name).
        if isinstance(val, bool):
            continue
        bounds = SANITY_BOUNDS.get(field)
        if bounds and isinstance(val, (int, float)):
            lo, hi = bounds
            if not (lo <= val <= hi):
                rejected[field] = f"{val} out of bounds [{lo}, {hi}]"
                continue
        # Dropped-decimal repair, ahead of the monotonicity and delta gates so
        # a repaired value is judged on its merits rather than as a 10x jump.
        if (field in COUNTER_FIELDS and broker
                and isinstance(val, (int, float))):
            prev_str = broker.get_last(field)
            if prev_str:
                try:
                    repaired = _counter_scale_repair(field, float(val),
                                                     float(prev_str))
                except ValueError:
                    repaired = None
                if repaired is not None:
                    event(logging.WARNING, "counter_decimal_repaired",
                          "counter read as a whole number a power of ten too "
                          "large — restoring the dropped decimal point",
                          field=field, raw=val, value=repaired,
                          prev=float(prev_str))
                    values[field] = repaired
                    val = repaired
        if field in COUNTER_FIELDS and broker and isinstance(val, (int, float)):
            prev_str = broker.get_last(field)
            if prev_str:
                try:
                    prev = float(prev_str)
                    if val < prev:
                        verdict = _counter_reset_verdict(
                            field, float(val), prev, values, broker, allow_delta_override)
                        if verdict == "accept":
                            _DECREASE_CONFIRM.pop(field, None)
                            _DELTA_CONFIRM.pop(field, None)
                            continue
                        if verdict == "pending":
                            _DECREASE_CONFIRM.pop(field, None)
                            rejected[field] = (
                                f"{val} dropped from {prev}; reset date "
                                f"{values.get(COUNTER_SINCE_FIELDS[field])} awaiting "
                                f"confirmation")
                            # Hold the date back too, so it can never run ahead
                            # of the value it describes.
                            rejected[COUNTER_SINCE_FIELDS[field]] = (
                                "held until the counter reset is confirmed")
                            continue
                        # Same N-confirmation breaker as MAX_DELTA_PER_CYCLE.
                        # Catches OCR-inflated retained baselines that have
                        # locked the counter at an unreachably-high value:
                        # if the field reads consistently lower for N cycles,
                        # the inflated baseline is wrong and the new value
                        # should be accepted as truth.
                        max_drop = (MAX_DELTA_PER_CYCLE.get(field, 0.0)
                                    * COUNTER_MAX_CONFIRMABLE_DECREASE_BUDGETS)
                        if max_drop and prev - val > max_drop:
                            # Too large to be the unwinding of a small
                            # inflation; a steady misread, not a correction.
                            # See COUNTER_MAX_CONFIRMABLE_DECREASE_BUDGETS.
                            _DECREASE_CONFIRM.pop(field, None)
                            rejected[field] = (
                                f"{val} decreased from {prev} by {prev - val:g} "
                                f"(> {max_drop:g}; not confirmable)")
                            continue
                        if allow_delta_override:
                            tracked = _DECREASE_CONFIRM.get(field)
                            if tracked and abs(val - tracked[0]) <= DECREASE_CONFIRM_TOLERANCE:
                                count = tracked[1] + 1
                            else:
                                count = 1
                            if count >= DELTA_CONFIRM_THRESHOLD:
                                event(logging.WARNING, "decrease_override_accepted",
                                      "accepting decreased counter after persistent confirmation",
                                      field=field, value=val, prev=prev,
                                      confirmations=count)
                                _DECREASE_CONFIRM.pop(field, None)
                                continue
                            _DECREASE_CONFIRM[field] = (val, count)
                            rejected[field] = (
                                f"{val} decreased from {prev} "
                                f"(confirm {count}/{DELTA_CONFIRM_THRESHOLD})")
                        else:
                            rejected[field] = f"{val} decreased from {prev}"
                        continue
                    elif allow_delta_override:
                        # No longer decreasing — clear the tracker.
                        _DECREASE_CONFIRM.pop(field, None)
                except ValueError:
                    pass
        max_delta = MAX_DELTA_PER_CYCLE.get(field)
        if max_delta is not None and broker and isinstance(val, (int, float)):
            prev_str = broker.get_last(field)
            if prev_str:
                try:
                    prev = float(prev_str)
                    allowed, scale = _delta_allowance(field, max_delta)
                    over = abs(val - prev) > allowed
                    # A counter cannot multiply. Reject without touching
                    # _DELTA_CONFIRM, so a repeatably-misread glyph can never
                    # be promoted to baseline the way a real move is. This is
                    # the protection SANITY_BOUNDS gives every narrowly-bounded
                    # field and cannot give these; see COUNTER_IMPLAUSIBLE_RATIO.
                    if (over and field in COUNTER_FIELDS
                            and prev >= COUNTER_RATIO_GUARD_MIN_PREV
                            and val >= prev * COUNTER_IMPLAUSIBLE_RATIO):
                        _DELTA_CONFIRM.pop(field, None)
                        rejected[field] = (
                            f"{val} is {val / prev:.1f}x prev={prev} "
                            f"(counter cannot exceed {COUNTER_IMPLAUSIBLE_RATIO:g}x; "
                            f"not confirmable)")
                        continue
                    if (over and allow_delta_override and field in COUNTER_FIELDS
                            and field.endswith("_h")):
                        accepted_ts = _LAST_ACCEPTED_TS.get(field)
                        if accepted_ts is not None:
                            elapsed_h = max(0.0, time.time() - accepted_ts) / 3600.0
                            physical_max = elapsed_h + COUNTER_PHYSICAL_TIME_MARGIN_H
                            if val - prev > physical_max:
                                _DELTA_CONFIRM.pop(field, None)
                                rejected[field] = (
                                    f"{val} advances {val - prev:g} h from prev={prev} "
                                    f"in {elapsed_h:.1f} h elapsed (hour meter cannot "
                                    f"outrun the clock; not confirmable)")
                                continue
                    if over and allow_delta_override:
                        tol = max(1.0, max_delta * 0.1)
                        tracked = _DELTA_CONFIRM.get(field)
                        if tracked and abs(val - tracked[0]) <= tol:
                            count = tracked[1] + 1
                        else:
                            count = 1
                        if count >= DELTA_CONFIRM_THRESHOLD:
                            event(logging.WARNING, "delta_override_accepted",
                                  "accepting out-of-delta value after persistent confirmation",
                                  field=field, value=val, prev=prev,
                                  delta=val - prev, max_delta=max_delta,
                                  allowed=round(allowed, 2), elapsed_scale=round(scale, 2),
                                  confirmations=count)
                            _DELTA_CONFIRM.pop(field, None)
                            continue
                        _DELTA_CONFIRM[field] = (val, count)
                        rejected[field] = (
                            f"{val} delta={val - prev:+.1f} exceeds ±{allowed:g} "
                            f"(base ±{max_delta:g} x{scale:.2f} elapsed) "
                            f"from prev={prev} (confirm {count}/{DELTA_CONFIRM_THRESHOLD})")
                    elif over:
                        rejected[field] = (
                            f"{val} delta={val - prev:+.1f} exceeds ±{allowed:g} "
                            f"(base ±{max_delta:g} x{scale:.2f} elapsed) "
                            f"from prev={prev}")
                    elif allow_delta_override:
                        _DELTA_CONFIRM.pop(field, None)
                except ValueError:
                    pass
    return rejected

def run_cycle(broker: Optional[MqttBroker], dry_run: bool = False, first_run_ref: Optional[list[bool]] = None) -> CycleResult:
    """One full cycle, gated by COORD.try_begin_cycle().

    A second concurrent caller returns CycleResult(status='busy') immediately
    rather than racing the in-flight cycle. broker=None for pure dry-run.
    """
    if not COORD.try_begin_cycle():
        event(logging.WARNING, "cycle_busy_skip", "another cycle already running, skipping")
        m_runs.labels(status="busy").inc()
        return CycleResult(status="busy", values={})

    event(logging.INFO, "cycle_start", "cycle starting")
    final_status = "error"
    # Whether this cycle already logged its own closing line. Only the success
    # path does; see the `finally` below for why the rest need one too.
    terminal_logged = False
    final_error: Optional[str] = None
    try:
        if COORD.is_maintenance():
            event(logging.INFO, "maintenance", "scraper in maintenance mode (Stop button), skipping cycle")
            m_runs.labels(status="maintenance").inc()
            if broker and not dry_run:
                broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "maintenance", retain=True)
            final_status = "maintenance"
            return CycleResult(status="maintenance", values={})
        if broker and broker.is_paused():
            event(logging.INFO, "paused", "scraper paused via MQTT toggle")
            m_runs.labels(status="paused").inc()
            if not dry_run:
                broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "paused", retain=True)
            final_status = "paused"
            return CycleResult(status="paused", values={})

        try:
            client = vnc_connect()
        except Exception as e:
            event(logging.WARNING, "vnc_connect_failed", "VNC connect failed (likely busy)", error=str(e))
            m_runs.labels(status="busy").inc()
            _publish_availability(broker, dry_run, online=False)
            if broker and not dry_run:
                broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "busy", retain=True)
            final_status, final_error = "busy", str(e)
            return CycleResult(status="busy", values={})

        alerts: list[dict] = []
        try:
            # First, dismiss any alert modal(s) currently on screen. These pop
            # over any screen and block navigation until OK is clicked. The
            # helper publishes each one to MQTT before dismissing.
            COORD.set_phase("alerts")
            alerts = _handle_alert_modal(client, broker, dry_run)
            # The clear/keep decision is NOT made here any more. It needs the
            # red header banner, which is only read once the screens have been
            # captured — see _reconcile_alert_state() below.

            screens_needed = sorted({spec.screen for spec in BBOXES.values()} | {"main"})

            def _capture_and_ocr() -> dict[str, object]:
                """Navigate each needed screen, capture, OCR everything, record in COORD."""
                img_by_screen: dict[str, Image.Image] = {}
                for screen_name in screens_needed:
                    # Check the Stop button between every screen — the user's
                    # manual VNC session is blocked as long as this cycle holds
                    # the single VNC slot, so bail out at the next safe seam
                    # rather than finishing all 8 screens.
                    if COORD.is_maintenance():
                        raise _MaintenanceAbort()
                    COORD.set_phase("navigating", detail=f"→ {screen_name}")
                    COORD.set_target(screen_name)
                    if not navigate_to(client, screen_name):
                        raise _NavFail(screen_name)
                    # Extra settle time before capturing for OCR. navigate_to
                    # returns as soon as the header hash matches, which can
                    # fire 1-2 frames before the rest of the screen (counter
                    # value rows, status bars) has finished drawing in —
                    # partial captures made og_h read 31 (real 36177) and
                    # fussbodenheizung_h read 398831 (real 39881) every cycle
                    # while rla_pumpe_h (top row) read correctly. 2s is the
                    # shortest delay that consistently gave full redraws in
                    # testing; total cycle adds ~16s.
                    time.sleep(2.0)
                    img = vnc_capture(client)
                    img_by_screen[screen_name] = img
                    COORD.update_after_capture(screen_name, img)
                    # Operator commands run here, not on the MQTT thread: we
                    # already hold the VNC slot and are already standing on the
                    # right screen, so no extra navigation and no race.
                    if screen_name == LAGERRAUM_BEFUELLT_SCREEN:
                        _maybe_press_lagerraum_befuellt(client, broker, dry_run, img)
                COORD.set_phase("ocr")
                COORD.set_target(None)
                v = _ocr_all(img_by_screen)
                for field, val in v.items():
                    COORD.record_value(field, val)
                return v

            try:
                values = _capture_and_ocr()
            except _NavFail as nf:
                final_status = "navigation_failed"
                final_error = f"could not reach {nf.screen}"
                nav_result = _handle_nav_fail(client, broker, dry_run, nf.screen)
                if nav_result.error:
                    final_error += f" ({nav_result.error})"
                return nav_result
            except _MaintenanceAbort:
                event(logging.INFO, "maintenance_abort",
                      "cycle aborted mid-flight by Stop button, releasing VNC")
                m_runs.labels(status="maintenance").inc()
                if broker and not dry_run:
                    broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "maintenance", retain=True)
                final_status = "maintenance"
                return CycleResult(status="maintenance", values={})

            # First sanity pass. If any field trips, re-capture + re-OCR
            # everything once — the heater's UI occasionally redraws mid-frame
            # and a slightly different capture resolves transient OCR misreads
            # (e.g. '35' read as '357' when the bbox overlaps a row boundary).
            # On the retry pass we enable the delta-override so persistent
            # out-of-delta reads can advance their confirm counter.
            rejected = _sanity_check(values, broker)
            if rejected:
                event(logging.WARNING, "sanity_retry",
                      "sanity failed on first pass, re-capturing + re-OCR'ing",
                      rejected=rejected)
                try:
                    values_retry = _capture_and_ocr()
                except _NavFail as nf:
                    final_status = "navigation_failed"
                    final_error = f"could not reach {nf.screen} (on retry)"
                    return _handle_nav_fail(client, broker, dry_run, nf.screen)
                except _MaintenanceAbort:
                    event(logging.INFO, "maintenance_abort",
                          "cycle aborted mid-retry by Stop button, releasing VNC")
                    m_runs.labels(status="maintenance").inc()
                    if broker and not dry_run:
                        broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "maintenance", retain=True)
                    final_status = "maintenance"
                    return CycleResult(status="maintenance", values={})
                values = values_retry
                rejected = _sanity_check(values, broker, allow_delta_override=True)
        finally:
            # Best-effort: park the heater on the main screen so (a) the next
            # cycle always starts from a known state, and (b) when the user
            # walks up to the physical touchscreen they see the overview
            # rather than whatever sub-page we happened to OCR last. Skip
            # when maintenance was just triggered — the whole point of Stop
            # is to release VNC *now*, not click a few more times first.
            if not COORD.is_maintenance():
                try:
                    if navigate_to(client, "main", max_steps=6):
                        COORD.set_current_screen("main")
                except Exception as e:
                    event(logging.DEBUG, "return_to_main_failed",
                          "best-effort return to main failed",
                          error=str(e))
            try:
                client.disconnect()
            except Exception:
                pass

        # Now that the screens have been read, `alert/active` can be judged
        # against both fault surfaces rather than the dialog alone.
        _reconcile_alert_state(broker, dry_run, alerts, values.get("alarm_banner"))
        # A REJECTED read is as worth seeing as a missing one: ww_ist_temp read
        # 4-8 °C against bounds of [20, 90] and was held back for 6 h on
        # 2026-10-02 — a wrong number, not an empty one, so the None path never
        # recorded its frame. The retry pass recaptures every screen, so the
        # capture on hand is the one that produced the final rejected value.
        for f in rejected:
            spec = BBOXES.get(f)
            if spec is not None:
                COORD.record_miss(f, spec.screen)

        # Partial publish: skip rejected fields, publish the rest. One stuck
        # OCR field must not freeze the other 33. `sanity_failed` is reserved
        # for the edge case where every readable field was rejected — that
        # implies the scrape is globally broken (wrong screen, alert modal).
        accepted = {f: v for f, v in values.items() if v is not None and f not in rejected}
        # Fields that OCR'd to None. These are in NEITHER counter, which is
        # precisely why a dead field can hide behind a healthy accepted_count.
        missing = sorted(f for f, v in values.items() if v is None)
        for f in missing:
            m_field_missing.labels(field=f).inc()
            n = _FIELD_NONE_STREAK.get(f, 0) + 1
            _FIELD_NONE_STREAK[f] = n
            if n >= FIELD_UNAVAILABLE_AFTER_CYCLES:
                _publish_field_availability(broker, dry_run, f, online=False)
        for f in values:
            if values[f] is not None:
                _FIELD_NONE_STREAK.pop(f, None)
                _publish_field_availability(broker, dry_run, f, online=True)
        if rejected and not accepted:
            event(logging.ERROR, "sanity_check_failed",
                  "all fields rejected", rejected=rejected)
            m_runs.labels(status="sanity_failed").inc()
            _publish_availability(broker, dry_run, online=False)
            if broker and not dry_run:
                broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "sanity_failed", retain=True)
            final_status, final_error = "sanity_failed", "all fields rejected"
            return CycleResult(status="sanity_failed", values=values)

        if rejected:
            event(logging.WARNING, "sanity_partial",
                  "cycle publishing with some fields held back",
                  rejected=rejected, accepted_count=len(accepted))

        if broker and not dry_run:
            COORD.set_phase("publishing")
            if first_run_ref and first_run_ref[0]:
                publish_discovery(broker)
                first_run_ref[0] = False
            now_ts = time.time()
            for field, val in accepted.items():
                # Age the delta budget from when THIS field's baseline landed.
                _LAST_ACCEPTED_TS[field] = now_ts
                # bool MUST come before str() — isinstance(True, int) is True in
                # Python, and "True"/"False" is not what HA's binary_sensor
                # discovery expects; it'd leave the entity as "unavailable"
                # until someone publishes "on"/"off".
                if isinstance(val, bool):
                    payload = "on" if val else "off"
                else:
                    payload = str(val)
                # Retain sensor values so HA recovers state on restart and the
                # delta check in _sanity_check has a stable baseline after a
                # pod restart. Non-retained publishes were dropping HA entities
                # to "unknown" after every HA reload.
                broker.publish(f"{MQTT_TOPIC_PREFIX}/{field}", payload, retain=True)
                event(logging.DEBUG, "mqtt_published", "value published", field=field, value=val)
            status = "partial" if rejected else "ok"
            broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", status, retain=True)
            broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/last_run",
                           datetime.now(timezone.utc).isoformat(), retain=True)

        duration = time.time() - COORD.cycle_started_ts
        m_last_run.set(time.time())
        m_last_dur.set(duration)
        result_status = "partial" if rejected else "ok"
        m_runs.labels(status=result_status).inc()
        # A cycle that produced values is the definition of fresh data.
        _publish_availability(broker, dry_run, online=True)
        ui_language_after_cycle_ok(broker, dry_run)
        final_status = result_status
        event(logging.INFO, "cycle_complete",
              f"cycle {result_status}", duration_s=round(duration, 2),
              accepted_count=len(accepted), rejected_count=len(rejected),
              missing_count=len(missing), missing_fields=missing)
        terminal_logged = True
        return CycleResult(status=result_status, values=values)
    except Exception as e:
        final_status, final_error = "error", str(e)
        _publish_availability(broker, dry_run, online=False)
        event(logging.ERROR, "cycle_error", "unhandled cycle exception", error=str(e))
        raise
    finally:
        # Every cycle closes with exactly one terminal line. Only the success
        # path used to log one, so a failed cycle incremented
        # runs_total{status="navigation_failed"} and then simply stopped
        # talking: anyone triaging from logs alone saw a `cycle_start` with no
        # end and had to reconcile against Prometheus to learn whether it had
        # failed or was still hung. Observed 2026-09-06 10:23:49, where a clean
        # fail-and-retry read as a hang for several minutes.
        if not terminal_logged:
            _log_cycle_terminal(final_status, final_error,
                                COORD.cycle_started_ts)
        COORD.end_cycle(final_status, error=final_error)

# Terminal outcomes the operator asked for. These are idles, not faults, so
# they close at INFO and must never look like a failure to anyone triaging.
CYCLE_OPERATOR_IDLE_STATUSES = ("paused", "maintenance")

def _log_cycle_terminal(final_status: str, final_error: Optional[str],
                        started_ts: float) -> None:
    """Emit the one closing line for a cycle that did not reach `cycle_complete`.

    Only the success path used to log an ending, so a failed cycle incremented
    runs_total{status="navigation_failed"} and then simply stopped talking.
    Triaging from logs alone showed a `cycle_start` with no end, and telling
    "failed, will retry" from "hung" meant reconciling against Prometheus.
    Observed 2026-09-06 10:23:49, where a clean fail-and-retry read as a hang
    for several minutes.
    """
    event(logging.INFO if final_status in CYCLE_OPERATOR_IDLE_STATUSES
          else logging.ERROR,
          "cycle_end", f"cycle {final_status}",
          status=final_status, error=final_error,
          duration_s=round(time.time() - started_ts, 2))

def _publish_availability(broker: Optional[MqttBroker], dry_run: bool, online: bool) -> None:
    """Mark the HEATER sensors available/unavailable in HA.

    Called only on terminal cycle outcomes that say something about data
    freshness. Deliberately NOT called for `paused`/`maintenance`: those are
    operator-initiated idles where the operator already knows why data stopped,
    and scraper_status reports them. A failure the operator did not ask for is
    exactly the case that used to freeze 38 sensors silently."""
    if not broker or dry_run:
        return
    broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/availability",
                   "online" if online else "offline", retain=True)


def _handle_nav_fail(client, broker: Optional[MqttBroker], dry_run: bool, screen: str) -> CycleResult:
    try:
        img = vnc_capture(client)
        buf = BytesIO()
        img.save(buf, format="PNG")
        b64 = base64.b64encode(buf.getvalue()).decode()
    except Exception:
        b64 = None
    m_runs.labels(status="navigation_failed").inc()
    lang_tag = ui_language_after_nav_fail(client, broker, dry_run)
    _publish_availability(broker, dry_run, online=False)
    if broker and not dry_run and b64:
        broker.publish(f"{MQTT_DIAG_TOPIC_PREFIX}/scraper/last_error_image", b64, retain=True)
        broker.publish(f"{MQTT_TOPIC_PREFIX}/scraper/status", "navigation_failed", retain=True)
    return CycleResult(status="navigation_failed", values={}, error_image_b64=b64,
                       error=lang_tag)

# =============================================================================
# CLI subcommands
# =============================================================================

def _ts() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")

def cmd_probe(args) -> None:
    client = vnc_connect()
    try:
        path = screenshot_path(f"probe-{_ts()}.png")
        vnc_capture(client, save_path=path)
        print(f"saved {path}")
    finally:
        client.disconnect()

def cmd_click(args) -> None:
    client = vnc_connect()
    try:
        vnc_click(client, args.x, args.y)
        time.sleep(CLICK_DELAY_SECONDS)
        path = screenshot_path(f"click-{args.x}x{args.y}-{_ts()}.png")
        vnc_capture(client, save_path=path)
        print(f"clicked ({args.x},{args.y}); saved {path}")
    finally:
        client.disconnect()

def cmd_explore(args) -> None:
    client = vnc_connect()
    try:
        path = screenshot_path(f"explore-00-{_ts()}.png")
        vnc_capture(client, save_path=path)
        print(f"start: {path}")
        i = 1
        while True:
            line = input("next click 'x y label' (q to quit): ").strip()
            if line.lower() in ("q", "quit", "exit"):
                break
            parts = line.split(maxsplit=2)
            if len(parts) < 2:
                print("usage: <x> <y> [label]")
                continue
            try:
                x, y = int(parts[0]), int(parts[1])
            except ValueError:
                print("x and y must be integers")
                continue
            label = parts[2] if len(parts) == 3 else f"step{i}"
            vnc_click(client, x, y)
            time.sleep(CLICK_DELAY_SECONDS)
            path = screenshot_path(f"explore-{i:02d}-{label.replace(' ', '_')}-{_ts()}.png")
            vnc_capture(client, save_path=path)
            print(f"  → {path}")
            i += 1
    finally:
        client.disconnect()

def _parse_region(s: str) -> tuple[int, int, int, int]:
    parts = [int(p.strip()) for p in s.split(",")]
    if len(parts) != 4:
        raise argparse.ArgumentTypeError("region must be x,y,w,h")
    return tuple(parts)  # type: ignore[return-value]

def cmd_ocr(args) -> None:
    img = Image.open(args.image)
    raw = ocr(img, args.region, args.psm, lang=args.lang, invert=args.invert)
    print(f"raw: {raw!r}")
    for kind in ("float", "int"):
        try:
            print(f"as {kind}: {parse_value(raw, kind)}")
        except Exception as e:
            print(f"as {kind}: error {e}")

def cmd_hash(args) -> None:
    img = Image.open(args.image)
    print(region_hash(img, args.region))

def cmd_cycle(args) -> None:
    broker: Optional[MqttBroker] = None
    if not args.no_mqtt:
        broker = MqttBroker()
        broker.connect()
        time.sleep(2)  # let retained messages arrive
    try:
        result = run_cycle(broker, dry_run=args.dry_run, first_run_ref=[True])
        print(json.dumps({"status": result.status, "values": result.values}, indent=2, default=str))
    finally:
        if broker:
            broker.disconnect()

def cmd_navigate(args) -> None:
    """Navigate to a named screen, capture the result."""
    client = vnc_connect()
    try:
        ok = navigate_to(client, args.screen)
        path = screenshot_path(f"navigate-{args.screen}-{_ts()}.png")
        vnc_capture(client, save_path=path)
        print(f"{'ok' if ok else 'FAILED'}; saved {path}")
    finally:
        client.disconnect()

def cmd_screens(args) -> None:
    """List configured screens and their calibration status."""
    print(f"{'name':25s} {'parent':20s} status")
    for name, s in SCREENS.items():
        status = "calibrated" if s.expected_hash else "TODO"
        print(f"  {name:25s} {(s.parent or '-'):20s} {status}")
    print()
    print(f"{len(EDGES)} forward edges:")
    for (src, dst), xy in EDGES.items():
        print(f"  {src:22s} → {dst:22s} @ {xy}")

def cmd_calibrate(args) -> None:
    """Capture current screen, hash the configured region, write to SCREENS[name].expected_hash.

    Use after navigating to a screen via `navigate` or `explore`.

    Takes SEVERAL captures and refuses to emit a constant unless they all
    agree, and unless the screen's own `ocr_text` is actually visible. The
    single-capture version of this command is how three wrong constants got
    pasted into source in 3b0ddc2 and produced ~14 bogus "drift" warnings per
    cycle for a month: one torn mid-redraw framebuffer is indistinguishable
    from a settled one when you only look once.
    """
    name = args.screen
    if name not in SCREENS:
        sys.exit(f"unknown screen: {name}. Add it to SCREENS first.")
    screen = SCREENS[name]
    region = screen.hash_region

    shots = max(2, int(getattr(args, "samples", 3)))
    client = vnc_connect()
    imgs = []
    try:
        for i in range(shots):
            if i:
                time.sleep(1.0)
            imgs.append(vnc_capture(client))
    finally:
        client.disconnect()

    hashes = [region_hash(im, region) for im in imgs]
    img = imgs[-1]
    if len(set(hashes)) != 1:
        sys.exit(
            f"UNSTABLE: {shots} captures of {name} {region} produced "
            f"{len(set(hashes))} different hashes: {sorted(set(hashes))}\n"
            "Refusing to emit a constant. Either the region contains something "
            "time-varying (pick a static sub-region), or the screen had not "
            "settled. Do NOT paste any of these."
        )
    if screen.ocr_text:
        seen = ocr(img, screen.ocr_region or region, FIELD_TEXT, lang="deu")
        if screen.ocr_text.lower() not in seen.lower():
            sys.exit(
                f"WRONG SCREEN: expected ocr_text {screen.ocr_text!r} but OCR "
                f"read {seen.strip()[:120]!r}. Refusing to emit a constant."
            )
    h = hashes[0]
    print(f"screen={name} region={region} hash={h}  ({shots} captures agree)")
    save_path = screenshot_path(f"calibrate-{name}-{_ts()}.png")
    img.save(save_path)
    print(f"saved {save_path}")
    print()
    print("Paste this into SCREENS[\"%s\"].expected_hash:" % name)
    print(f'    expected_hash="{h}",')

def cmd_learn_templates(args) -> None:
    """Extract per-digit PNG templates from a known-good capture.

    Usage:
      python main.py learn-templates IMAGE  x,y,w,h  EXPECTED_DIGITS

    Example:
      python main.py learn-templates screenshots/p3.png 410,135,140,28 36177

    The bbox is segmented by column whitespace; each glyph is saved as
    templates/<digit>.png matching the corresponding character in
    EXPECTED_DIGITS. Running multiple times overwrites earlier templates —
    run against your cleanest capture.
    """
    img = Image.open(args.image)
    region = args.region
    strip = crop(img, region)
    glyphs = _segment_digits(strip)
    expected = args.expected
    if len(glyphs) != len(expected):
        sys.exit(f"segmentation mismatch: got {len(glyphs)} glyphs, "
                 f"expected {len(expected)} for {expected!r}. "
                 f"Check the bbox or the expected string.")
    TEMPLATES_DIR.mkdir(exist_ok=True)
    for g, d in zip(glyphs, expected):
        if d not in "0123456789":
            print(f"skipping non-digit {d!r}")
            continue
        dest = TEMPLATES_DIR / f"{d}.png"
        g.save(dest)
        print(f"wrote {dest} ({g.size[0]}x{g.size[1]})")
    # Invalidate cache so next OCR picks up fresh templates.
    global _TEMPLATE_CACHE
    _TEMPLATE_CACHE = None
    # Round-trip self-check.
    tpl = _load_templates()
    readback = "".join(_match_glyph(g, tpl) or "?" for g in glyphs)
    status = "ok" if readback == expected else "MISMATCH"
    print(f"self-check: read back {readback!r} (expected {expected!r}) — {status}")

def cmd_run(args) -> None:
    if not VNC_HOST:
        sys.exit("VNC_HOST not set")
    m_up.set(1)
    # Seed cycle_completed_ts so /healthz doesn't 503 before the first cycle finishes.
    with COORD.state_lock:
        COORD.cycle_completed_ts = time.time()
    start_http_server()
    broker: Optional[MqttBroker] = None
    if not args.no_mqtt:
        broker = MqttBroker()
        broker.connect()
        time.sleep(2)
    first_run_ref = [True]
    event(logging.INFO, "startup", "scraper started",
          interval_s=SCRAPE_INTERVAL_SECONDS, mqtt=not args.no_mqtt)
    try:
        while True:
            try:
                run_cycle(broker, dry_run=args.no_mqtt, first_run_ref=first_run_ref)
            except Exception as e:
                event(logging.ERROR, "cycle_error", "unhandled cycle exception", error=str(e))
            time.sleep(args.interval if args.interval else SCRAPE_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        event(logging.INFO, "shutdown", "interrupted")
    finally:
        if broker:
            broker.disconnect()

def main() -> None:
    p = argparse.ArgumentParser(prog="solarfocus-scraper")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("probe", help="connect VNC and capture main screen").set_defaults(func=cmd_probe)

    pc = sub.add_parser("click", help="click at (x,y), capture result")
    pc.add_argument("x", type=int)
    pc.add_argument("y", type=int)
    pc.set_defaults(func=cmd_click)

    sub.add_parser("explore", help="interactive click-and-capture loop").set_defaults(func=cmd_explore)

    po = sub.add_parser("ocr", help="OCR a region of an image file")
    po.add_argument("image")
    po.add_argument("region", type=_parse_region, help="x,y,w,h")
    po.add_argument("--psm", default=FIELD_NUM, help=f"tesseract config (default: {FIELD_NUM})")
    po.add_argument("--lang", default="deu")
    po.add_argument("--invert", action="store_true", help="invert image before OCR (helps for white-on-dark)")
    po.set_defaults(func=cmd_ocr)

    ph = sub.add_parser("hash", help="sha256 of an image region")
    ph.add_argument("image")
    ph.add_argument("region", type=_parse_region, help="x,y,w,h")
    ph.set_defaults(func=cmd_hash)

    pcy = sub.add_parser("cycle", help="run one full cycle")
    pcy.add_argument("--dry-run", action="store_true", help="don't publish to MQTT")
    pcy.add_argument("--no-mqtt", action="store_true", help="don't connect to MQTT at all")
    pcy.set_defaults(func=cmd_cycle)

    pn = sub.add_parser("navigate", help="state-machine: drive VNC to a named screen")
    pn.add_argument("screen", help=f"one of: {', '.join(SCREENS.keys())}")
    pn.set_defaults(func=cmd_navigate)

    sub.add_parser("screens", help="list configured screens + edges").set_defaults(func=cmd_screens)

    pcal = sub.add_parser("calibrate", help="capture current screen, print hash for paste")
    pcal.add_argument("screen", help="screen name (must already exist in SCREENS)")
    pcal.add_argument("--samples", type=int, default=3,
                      help="captures that must agree before a hash is emitted (min 2)")
    pcal.set_defaults(func=cmd_calibrate)

    plt = sub.add_parser("learn-templates",
        help="extract per-digit PNG templates from a known-good capture")
    plt.add_argument("image", help="path to a saved screenshot")
    plt.add_argument("region", type=_parse_region,
        help="x,y,w,h of a horizontal digit strip")
    plt.add_argument("expected",
        help="the digit string the strip should contain (e.g. 36177)")
    plt.set_defaults(func=cmd_learn_templates)

    pr = sub.add_parser("run", help="production loop")
    pr.add_argument("--no-mqtt", action="store_true", help="dev mode: skip MQTT, just status UI + cycles")
    pr.add_argument("--interval", type=int, default=0, help="override SCRAPE_INTERVAL_SECONDS")
    pr.set_defaults(func=cmd_run)

    args = p.parse_args()
    args.func(args)

if __name__ == "__main__":
    main()

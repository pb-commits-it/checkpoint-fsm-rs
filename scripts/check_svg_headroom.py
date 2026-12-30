#!/usr/bin/env python3
"""Verify embedded WOFF2 fonts, >=8% text headroom, viewBox bounds, zero overlaps,
zero external URLs, zero commit SHAs, and README numeric parity across all 4 SVG plates."""

from __future__ import annotations

import base64
import io
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

from fontTools.ttLib import TTFont

REPO_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_SVGS = [
    REPO_ROOT / "assets" / "architecture-plate.svg",
    REPO_ROOT / "assets" / "architecture-plate-dark.svg",
    REPO_ROOT / "assets" / "benchmark-plate.svg",
    REPO_ROOT / "assets" / "benchmark-plate-dark.svg",
]
REQUIRED_FAMILIES = {"Instrument Serif", "Inter Tight", "Checkpoint Mono"}
REQUIRED_OFL_NOTICES = (
    "SIL OPEN FONT LICENSE Version 1.1",
    "Copyright 2017 IBM Corp.",
    "The Inter Project Authors",
    "The Instrument Serif Project Authors",
)
MIN_HEADROOM = 0.08

FONT_FACE_RE = re.compile(r"@font-face\s*\{([^}]+)\}", re.DOTALL | re.IGNORECASE)
FAMILY_RE = re.compile(r"font-family:\s*['\"]([^'\"]+)['\"]", re.IGNORECASE)
WEIGHT_RE = re.compile(r"font-weight:\s*(\d+)", re.IGNORECASE)
WOFF2_DATA_RE = re.compile(r"data:font/woff2;base64,([A-Za-z0-9+/=]+)")
EXTERNAL_URL_RE = re.compile(
    r"(?:url\(\s*['\"]?(?:https?:)?//|href=['\"](?:https?:)?//|@import\s+)",
    re.IGNORECASE,
)
SHA40_RE = re.compile(r"\b[0-9a-f]{40}\b")


def parse_embedded_fonts(style_text: str) -> dict[tuple[str, int], TTFont]:
    fonts: dict[tuple[str, int], TTFont] = {}
    for block in FONT_FACE_RE.findall(style_text):
        fam_m = FAMILY_RE.search(block)
        data_m = WOFF2_DATA_RE.search(block)
        if not fam_m or not data_m:
            continue
        family = fam_m.group(1).strip()
        w_m = WEIGHT_RE.search(block)
        weight = int(w_m.group(1)) if w_m else 400
        raw_b64 = data_m.group(1)
        if "\n" in raw_b64 or "\r" in raw_b64:
            raise AssertionError(f"WOFF2 data URI for {family} must be single-line")
        tt = TTFont(io.BytesIO(base64.b64decode(raw_b64)))
        fonts[(family, weight)] = tt
    return fonts


def measure_text_px(font: TTFont, text: str, font_size: float, letter_spacing: float = 0.0) -> float:
    upm = float(font["head"].unitsPerEm)
    cmap = font.getBestCmap() or {}
    hmtx = font["hmtx"].metrics
    total_units = 0.0
    for ch in text:
        gname = cmap.get(ord(ch))
        if not gname or gname not in hmtx:
            raise AssertionError(f"embedded WOFF2 missing glyph for {ch!r} (U+{ord(ch):04X})")
        total_units += float(hmtx[gname][0])
    width = (total_units / upm) * font_size
    if len(text) > 1 and letter_spacing != 0.0:
        width += letter_spacing * (len(text) - 1)
    return width


def parse_px(val: str | None, default: float = 0.0) -> float:
    return float(val.strip().removesuffix("px")) if val else default


def select_font(fonts: dict[tuple[str, int], TTFont], family: str, weight: int) -> TTFont:
    fam = family.split(",")[0].strip().strip("'\"")
    if (fam, weight) in fonts:
        return fonts[(fam, weight)]
    if (fam, 400) in fonts:
        return fonts[(fam, 400)]
    raise AssertionError(f"no embedded WOFF2 font for ({fam!r}, {weight})")


def check_svg(svg_path: Path, readme_text: str | None) -> tuple[int, float, int]:
    if not svg_path.is_file():
        raise AssertionError(f"missing SVG plate: {svg_path}")
    raw = svg_path.read_text("utf-8")
    stripped = re.sub(r"data:font/woff2;base64,[A-Za-z0-9+/=]+", "", raw)
    if EXTERNAL_URL_RE.search(stripped):
        raise AssertionError(f"{svg_path.name} contains external URL reference")
    if SHA40_RE.search(stripped):
        raise AssertionError(f"{svg_path.name} contains a 40-hex commit SHA (use crate version v0.1.0)")

    root = ET.fromstring(raw)
    metadata_els = [el for el in list(root) if el.tag.endswith("metadata")]
    if not metadata_els:
        raise AssertionError(f"{svg_path.name} missing <metadata> OFL license element")
    metadata_text = "\n".join("".join(el.itertext()) for el in metadata_els)
    for notice in REQUIRED_OFL_NOTICES:
        if notice not in metadata_text:
            raise AssertionError(f"{svg_path.name} <metadata> missing required notice {notice!r}")

    vb_x, vb_y, vb_w, vb_h = [float(x) for x in root.attrib["viewBox"].split()]
    style_text = "\n".join((el.text or "") for el in root.iter() if el.tag.endswith("style"))
    fonts = parse_embedded_fonts(style_text)
    loaded = {fam for fam, _ in fonts}
    if not REQUIRED_FAMILIES.issubset(loaded):
        raise AssertionError(f"{svg_path.name} missing font families: {REQUIRED_FAMILIES - loaded}")
    for (fam, weight), tt in fonts.items():
        if len(tt.getGlyphOrder()) < 400:
            for rec in tt["name"].names:
                if rec.nameID in {1, 3, 4, 6, 16}:
                    val = rec.toUnicode()
                    if "plex" in val.lower():
                        raise AssertionError(
                            f"{svg_path.name}: subsetted WOFF2 ({fam!r}, {weight}) "
                            f"retains Reserved Font Name in nameID={rec.nameID}: {val!r}"
                        )

    boxes: list[tuple[float, float, float, float, str]] = []
    min_hr = 1.0
    parity_checked = 0

    for el in root.iter():
        if not el.tag.endswith("text"):
            continue
        content = "".join(el.itertext()).strip()
        if not content:
            continue
        family = el.attrib.get("font-family", "Inter Tight")
        weight = int(el.attrib.get("font-weight", "400"))
        size = parse_px(el.attrib.get("font-size"), 12.0)
        ls = parse_px(el.attrib.get("letter-spacing"), 0.0)
        x = float(el.attrib.get("x", "0"))
        y = float(el.attrib.get("y", "0"))
        anchor = el.attrib.get("text-anchor", "start")
        max_w_attr = el.attrib.get("data-max-width")
        if max_w_attr is None:
            raise AssertionError(f"{svg_path.name}: text {content!r} missing data-max-width")

        tt = select_font(fonts, family, weight)
        measured = measure_text_px(tt, content, size, ls)
        container = float(max_w_attr)
        hr = (container - measured) / container
        min_hr = min(min_hr, hr)
        if hr < MIN_HEADROOM:
            raise AssertionError(
                f"{svg_path.name}: text {content!r} measured {measured:.1f}px in "
                f"{container:.1f}px container -> headroom {hr * 100:.2f}% < 8%"
            )

        if anchor == "middle":
            left, right = x - measured / 2.0, x + measured / 2.0
        elif anchor == "end":
            left, right = x - measured, x
        else:
            left, right = x, x + measured
        top, bottom = y - size * 0.85, y + size * 0.25

        if left < vb_x + 4.0 or right > vb_x + vb_w - 4.0:
            raise AssertionError(f"{svg_path.name}: text {content!r} [{left:.1f}, {right:.1f}] overflows viewBox width")
        if top < vb_y + 4.0 or bottom > vb_y + vb_h - 4.0:
            raise AssertionError(f"{svg_path.name}: text {content!r} [{top:.1f}, {bottom:.1f}] overflows viewBox height")

        metric_tok = el.attrib.get("data-readme-metric")
        if metric_tok is not None and readme_text is not None:
            if metric_tok not in readme_text:
                raise AssertionError(
                    f"{svg_path.name}: benchmark metric {metric_tok!r} not found verbatim in README.md"
                )
            parity_checked += 1

        boxes.append((left, top, right, bottom, content))

    if len(boxes) < 12:
        raise AssertionError(f"{svg_path.name}: unexpectedly few text nodes ({len(boxes)})")

    for i in range(len(boxes)):
        l1, t1, r1, b1, s1 = boxes[i]
        for j in range(i + 1, len(boxes)):
            l2, t2, r2, b2, s2 = boxes[j]
            ox = min(r1, r2) - max(l1, l2)
            oy = min(b1, b2) - max(t1, t2)
            if ox > 1.0 and oy > 1.0:
                raise AssertionError(
                    f"{svg_path.name}: text overlap ({ox:.1f}x{oy:.1f}px) between {s1!r} and {s2!r}"
                )

    return len(boxes), min_hr, parity_checked


def main() -> int:
    readme_path = REPO_ROOT / "README.md"
    readme_text = readme_path.read_text("utf-8") if readme_path.is_file() else None
    for p in REQUIRED_SVGS:
        n_txt, min_hr, n_par = check_svg(p, readme_text)
        print(f"    {p.name}: OK ({n_txt} texts, min headroom {min_hr * 100:.1f}%, README parity tokens: {n_par})")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        raise SystemExit(1)

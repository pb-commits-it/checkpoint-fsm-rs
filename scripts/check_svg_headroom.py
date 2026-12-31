#!/usr/bin/env python3
"""Verify embedded WOFF2 fonts, >=8% text headroom, viewBox bounds, zero overlaps,
zero external URLs, zero commit SHAs, and README numeric parity across all 4 SVG plates.

Runs 100% offline using only Python 3 stdlib plus Node's built-in zlib brotli decoder
(zero pip/fontTools dependencies) and contains zero assert statements (safe under -O).
"""

from __future__ import annotations

import base64
import binascii
import dataclasses
import re
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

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

WOFF2_KNOWN_TAGS = (
    "cmap", "head", "hhea", "hmtx", "maxp", "name", "OS/2", "post",
    "cvt ", "fpgm", "glyf", "loca", "prep", "CFF ", "VORG", "EBDT",
    "EBLC", "gasp", "hdmx", "kern", "LTSH", "PCLT", "VDMX", "vhea",
    "vmtx", "BASE", "GDEF", "GPOS", "GSUB", "EBSC", "JSTF", "MATH",
    "CBDT", "CBLC", "COLR", "CPAL", "SVG ", "sbix", "acnt", "avar",
    "bdat", "bloc", "bsln", "cvar", "fdsc", "feat", "fmtx", "fvar",
    "gvar", "hsty", "just", "lcar", "mort", "morx", "opbd", "prop",
    "trak", "Zapf", "Silf", "Glat", "Gloc", "Feat", "Sill",
)

FONT_FACE_RE = re.compile(r"@font-face\s*\{([^}]+)\}", re.DOTALL | re.IGNORECASE)
FAMILY_RE = re.compile(r"font-family:\s*['\"]([^'\"]+)['\"]", re.IGNORECASE)
WEIGHT_RE = re.compile(r"font-weight:\s*(\d+)", re.IGNORECASE)
WOFF2_DATA_RE = re.compile(r"data:font/woff2;base64,([A-Za-z0-9+/=]+)")
EXTERNAL_URL_RE = re.compile(
    r"(?:url\(\s*['\"]?(?:https?:)?//|href=['\"](?:https?:)?//|@import\s+)",
    re.IGNORECASE,
)
SHA40_RE = re.compile(r"\b[0-9a-f]{40}\b")


class HeadroomError(Exception):
    """Fail-closed error raised on invalid WOFF2 data or SVG layout violations."""


@dataclasses.dataclass(frozen=True)
class Woff2FontMetrics:
    units_per_em: int
    num_glyphs: int
    cmap: dict[int, int]
    advances: list[int]
    names: dict[int, list[str]]


def _slice(buf: bytes, offset: int, length: int, what: str) -> bytes:
    if offset < 0 or length < 0 or offset + length > len(buf):
        raise HeadroomError(f"truncated WOFF2 {what} (offset={offset}, len={length}, total={len(buf)})")
    return buf[offset : offset + length]


def _unpack(fmt: str, buf: bytes, offset: int, what: str) -> tuple[Any, ...]:
    need = struct.calcsize(fmt)
    if offset < 0 or offset + need > len(buf):
        raise HeadroomError(f"truncated WOFF2 {what} (offset={offset}, need={need}, total={len(buf)})")
    return struct.unpack_from(fmt, buf, offset)


def _read_uint_base128(buf: bytes, pos: int) -> tuple[int, int]:
    accum = 0
    for i in range(5):
        if pos >= len(buf):
            raise HeadroomError("truncated WOFF2 UIntBase128")
        b = buf[pos]
        pos += 1
        if i == 0 and b == 0x80:
            raise HeadroomError("invalid WOFF2 UIntBase128 leading zero")
        if accum & 0xFE000000:
            raise HeadroomError("WOFF2 UIntBase128 overflow")
        accum = (accum << 7) | (b & 0x7F)
        if (b & 0x80) == 0:
            return accum, pos
    raise HeadroomError("WOFF2 UIntBase128 exceeded 5 bytes")


def _brotli_decompress(payload: bytes) -> bytes:
    try:
        proc = subprocess.run(
            [
                "node",
                "-e",
                (
                    "const fs=require('node:fs'), zlib=require('node:zlib');"
                    "const raw=fs.readFileSync(0);"
                    "process.stdout.write(zlib.brotliDecompressSync(raw));"
                ),
            ],
            input=payload,
            capture_output=True,
            check=True,
        )
    except (subprocess.CalledProcessError, OSError) as exc:
        raise HeadroomError(f"WOFF2 brotli decompression failed: {exc}") from exc
    return proc.stdout


def _parse_cmap_format4(cmap_tbl: bytes, num_glyphs: int) -> dict[int, int]:
    _ver, num_sub = _unpack(">HH", cmap_tbl, 0, "cmap header")
    selected_offset: int | None = None
    fallback_offset: int | None = None
    for i in range(num_sub):
        plat, enc, sub_off = _unpack(">HHI", cmap_tbl, 4 + i * 8, "cmap encoding record")
        if plat == 3 and enc == 1:
            selected_offset = sub_off
            break
        if plat == 0 and enc == 3 and fallback_offset is None:
            fallback_offset = sub_off
    sub_offset = selected_offset if selected_offset is not None else fallback_offset
    if sub_offset is None:
        raise HeadroomError("WOFF2 cmap missing Unicode BMP subtable (3,1) or (0,3)")

    sub_fmt, sub_len = _unpack(">HH", cmap_tbl, sub_offset, "cmap subtable header")
    if sub_fmt != 4:
        raise HeadroomError(f"unsupported WOFF2 cmap subtable format {sub_fmt} (only format 4 supported)")
    if sub_len < 16:
        raise HeadroomError(f"invalid WOFF2 cmap format 4 length {sub_len}")
    sub = _slice(cmap_tbl, sub_offset, sub_len, "cmap format 4 subtable")

    (seg_count_x2,) = _unpack(">H", sub, 6, "cmap format 4 segCountX2")
    if seg_count_x2 < 2 or (seg_count_x2 % 2) != 0:
        raise HeadroomError(f"invalid WOFF2 cmap format 4 segCountX2={seg_count_x2}")
    seg_count = seg_count_x2 // 2

    end_off = 14
    start_off = end_off + seg_count_x2 + 2
    delta_off = start_off + seg_count_x2
    range_off = delta_off + seg_count_x2
    if range_off + seg_count_x2 > len(sub):
        raise HeadroomError("truncated WOFF2 cmap format 4 segment arrays")

    mapping: dict[int, int] = {}
    for i in range(seg_count):
        (end_code,) = _unpack(">H", sub, end_off + 2 * i, "cmap.endCode")
        (start_code,) = _unpack(">H", sub, start_off + 2 * i, "cmap.startCode")
        (id_delta,) = _unpack(">h", sub, delta_off + 2 * i, "cmap.idDelta")
        id_range_pos = range_off + 2 * i
        (id_range,) = _unpack(">H", sub, id_range_pos, "cmap.idRangeOffset")
        if start_code == 0xFFFF and end_code == 0xFFFF:
            continue
        if start_code > end_code:
            raise HeadroomError(f"invalid WOFF2 cmap segment {start_code} > {end_code}")
        for cp in range(start_code, end_code + 1):
            if id_range == 0:
                gid = (cp + id_delta) & 0xFFFF
            else:
                glyph_pos = id_range_pos + id_range + 2 * (cp - start_code)
                (raw_gid,) = _unpack(">H", sub, glyph_pos, "cmap.glyphIdArray")
                gid = 0 if raw_gid == 0 else ((raw_gid + id_delta) & 0xFFFF)
            if gid >= num_glyphs:
                raise HeadroomError(f"WOFF2 cmap glyph id {gid} out of range (numGlyphs={num_glyphs})")
            mapping[cp] = gid
    return mapping


def _parse_name_table(name_tbl: bytes) -> dict[int, list[str]]:
    _fmt, count, str_offset = _unpack(">HHH", name_tbl, 0, "name header")
    records: dict[int, list[str]] = {}
    for i in range(count):
        plat, _enc, _lang, name_id, length, offset = _unpack(
            ">HHHHHH", name_tbl, 6 + i * 12, "name record"
        )
        raw_s = _slice(name_tbl, str_offset + offset, length, "name string")
        if plat in (0, 3):
            decoded = raw_s.decode("utf-16-be", errors="replace")
        else:
            decoded = raw_s.decode("latin-1", errors="replace")
        records.setdefault(name_id, []).append(decoded)
    return records


def parse_woff2_metrics(woff2_bytes: bytes) -> Woff2FontMetrics:
    if len(woff2_bytes) < 48 or woff2_bytes[:4] != b"wOF2":
        raise HeadroomError("invalid WOFF2 header")
    _flavor, total_len, num_tables, _reserved, _total_sfnt, total_comp = _unpack(
        ">IIHHII", woff2_bytes, 4, "WOFF2 header"
    )
    if total_len != len(woff2_bytes):
        raise HeadroomError(f"WOFF2 header length {total_len} != actual {len(woff2_bytes)}")
    if num_tables == 0:
        raise HeadroomError("WOFF2 has zero tables")

    pos = 48
    stream_offset = 0
    tables: dict[str, tuple[int, int, int]] = {}
    for _ in range(num_tables):
        (flags,) = _unpack(">B", woff2_bytes, pos, "table flags")
        pos += 1
        tag_idx = flags & 0x3F
        xform_ver = (flags >> 6) & 0x03
        if tag_idx == 63:
            raw_tag = _slice(woff2_bytes, pos, 4, "custom table tag")
            try:
                tag = raw_tag.decode("ascii")
            except UnicodeDecodeError as exc:
                raise HeadroomError(f"non-ASCII WOFF2 table tag: {raw_tag!r}") from exc
            pos += 4
        else:
            if tag_idx >= len(WOFF2_KNOWN_TAGS):
                raise HeadroomError(f"invalid WOFF2 known tag index {tag_idx}")
            tag = WOFF2_KNOWN_TAGS[tag_idx]

        orig_len, pos = _read_uint_base128(woff2_bytes, pos)
        has_xform = (xform_ver != 3) if tag in ("glyf", "loca") else (xform_ver != 0)
        if has_xform:
            entry_len, pos = _read_uint_base128(woff2_bytes, pos)
        else:
            entry_len = orig_len

        tables[tag] = (stream_offset, entry_len, xform_ver)
        stream_offset += entry_len

    for required in ("head", "hhea", "maxp", "hmtx", "cmap", "name"):
        if required not in tables:
            raise HeadroomError(f"WOFF2 missing required OpenType table {required!r}")

    if tables["hmtx"][2] != 0:
        raise HeadroomError(f"unsupported transformed WOFF2 hmtx table (xform_ver={tables['hmtx'][2]})")

    comp_slice = _slice(woff2_bytes, pos, total_comp, "compressed data stream")
    decompressed = _brotli_decompress(comp_slice)
    if len(decompressed) < stream_offset:
        raise HeadroomError(
            f"WOFF2 decompressed stream {len(decompressed)} < directory total {stream_offset}"
        )

    def get_table(name: str) -> bytes:
        off, length, _xv = tables[name]
        return _slice(decompressed, off, length, f"table {name!r}")

    head_tbl = get_table("head")
    hhea_tbl = get_table("hhea")
    maxp_tbl = get_table("maxp")
    hmtx_tbl = get_table("hmtx")
    cmap_tbl = get_table("cmap")
    name_tbl = get_table("name")

    (units_per_em,) = _unpack(">H", head_tbl, 18, "head.unitsPerEm")
    if units_per_em == 0:
        raise HeadroomError("WOFF2 head.unitsPerEm must be > 0")

    (num_hmetrics,) = _unpack(">H", hhea_tbl, 34, "hhea.numberOfHMetrics")
    (num_glyphs,) = _unpack(">H", maxp_tbl, 4, "maxp.numGlyphs")
    if num_hmetrics == 0 or num_glyphs < num_hmetrics:
        raise HeadroomError(
            f"invalid WOFF2 glyph metrics counts: numGlyphs={num_glyphs}, numberOfHMetrics={num_hmetrics}"
        )

    advances: list[int] = []
    for gid in range(num_hmetrics):
        adv, _lsb = _unpack(">Hh", hmtx_tbl, gid * 4, "hmtx longHorMetric")
        advances.append(adv)
    if num_glyphs > num_hmetrics:
        advances.extend([advances[-1]] * (num_glyphs - num_hmetrics))

    cmap = _parse_cmap_format4(cmap_tbl, num_glyphs)
    names = _parse_name_table(name_tbl)
    return Woff2FontMetrics(
        units_per_em=units_per_em,
        num_glyphs=num_glyphs,
        cmap=cmap,
        advances=advances,
        names=names,
    )


def parse_embedded_fonts(style_text: str) -> dict[tuple[str, int], Woff2FontMetrics]:
    fonts: dict[tuple[str, int], Woff2FontMetrics] = {}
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
            raise HeadroomError(f"WOFF2 data URI for {family} must be single-line")
        try:
            raw_bytes = base64.b64decode(raw_b64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise HeadroomError(f"invalid base64 WOFF2 for {family}: {exc}") from exc
        fonts[(family, weight)] = parse_woff2_metrics(raw_bytes)
    return fonts


def measure_text_px(
    font: Woff2FontMetrics,
    text: str,
    font_size: float,
    letter_spacing: float = 0.0,
) -> float:
    total_units = 0.0
    for ch in text:
        gid = font.cmap.get(ord(ch))
        if gid is None or gid >= len(font.advances):
            raise HeadroomError(f"embedded WOFF2 missing glyph for {ch!r} (U+{ord(ch):04X})")
        total_units += float(font.advances[gid])
    width = (total_units / float(font.units_per_em)) * font_size
    if len(text) > 1 and letter_spacing != 0.0:
        width += letter_spacing * (len(text) - 1)
    return width


def parse_px(val: str | None, default: float = 0.0) -> float:
    return float(val.strip().removesuffix("px")) if val else default


def select_font(
    fonts: dict[tuple[str, int], Woff2FontMetrics],
    family: str,
    weight: int,
) -> Woff2FontMetrics:
    fam = family.split(",")[0].strip().strip("'\"")
    if (fam, weight) in fonts:
        return fonts[(fam, weight)]
    if (fam, 400) in fonts:
        return fonts[(fam, 400)]
    raise HeadroomError(f"no embedded WOFF2 font for ({fam!r}, {weight})")


def check_svg(svg_path: Path, readme_text: str | None) -> tuple[int, float, int]:
    if not svg_path.is_file():
        raise HeadroomError(f"missing SVG plate: {svg_path}")
    raw = svg_path.read_text("utf-8")
    stripped = re.sub(r"data:font/woff2;base64,[A-Za-z0-9+/=]+", "", raw)
    if EXTERNAL_URL_RE.search(stripped):
        raise HeadroomError(f"{svg_path.name} contains external URL reference")
    if SHA40_RE.search(stripped):
        raise HeadroomError(f"{svg_path.name} contains a 40-hex commit SHA (use crate version v0.2.0)")

    try:
        root = ET.fromstring(raw)
    except ET.ParseError as exc:
        raise HeadroomError(f"{svg_path.name} XML parse failure: {exc}") from exc

    metadata_els = [el for el in list(root) if el.tag.endswith("metadata")]
    if not metadata_els:
        raise HeadroomError(f"{svg_path.name} missing <metadata> OFL license element")
    metadata_text = "\n".join("".join(el.itertext()) for el in metadata_els)
    for notice in REQUIRED_OFL_NOTICES:
        if notice not in metadata_text:
            raise HeadroomError(f"{svg_path.name} <metadata> missing required notice {notice!r}")

    vb_parts = root.attrib.get("viewBox", "").split()
    if len(vb_parts) != 4:
        raise HeadroomError(f"{svg_path.name} missing valid 4-part viewBox")
    vb_x, vb_y, vb_w, vb_h = [float(x) for x in vb_parts]

    style_text = "\n".join((el.text or "") for el in root.iter() if el.tag.endswith("style"))
    fonts = parse_embedded_fonts(style_text)
    loaded = {fam for fam, _ in fonts}
    if not REQUIRED_FAMILIES.issubset(loaded):
        raise HeadroomError(f"{svg_path.name} missing font families: {REQUIRED_FAMILIES - loaded}")

    for (fam, weight), fm in fonts.items():
        if fm.num_glyphs < 400:
            for nid in (1, 3, 4, 6, 16):
                for val in fm.names.get(nid, []):
                    if "plex" in val.lower():
                        raise HeadroomError(
                            f"{svg_path.name}: subsetted WOFF2 ({fam!r}, {weight}) "
                            f"retains Reserved Font Name in nameID={nid}: {val!r}"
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
            raise HeadroomError(f"{svg_path.name}: text {content!r} missing data-max-width")

        fm = select_font(fonts, family, weight)
        measured = measure_text_px(fm, content, size, ls)
        container = float(max_w_attr)
        if container <= 0.0:
            raise HeadroomError(f"{svg_path.name}: text {content!r} non-positive data-max-width")
        hr = (container - measured) / container
        min_hr = min(min_hr, hr)
        if hr < MIN_HEADROOM:
            raise HeadroomError(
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
            raise HeadroomError(
                f"{svg_path.name}: text {content!r} [{left:.1f}, {right:.1f}] overflows viewBox width"
            )
        if top < vb_y + 4.0 or bottom > vb_y + vb_h - 4.0:
            raise HeadroomError(
                f"{svg_path.name}: text {content!r} [{top:.1f}, {bottom:.1f}] overflows viewBox height"
            )

        metric_tok = el.attrib.get("data-readme-metric")
        if metric_tok is not None and readme_text is not None:
            if metric_tok not in readme_text:
                raise HeadroomError(
                    f"{svg_path.name}: benchmark metric {metric_tok!r} not found verbatim in README.md"
                )
            parity_checked += 1

        boxes.append((left, top, right, bottom, content))

    if len(boxes) < 12:
        raise HeadroomError(f"{svg_path.name}: unexpectedly few text nodes ({len(boxes)})")

    for i in range(len(boxes)):
        l1, t1, r1, b1, s1 = boxes[i]
        for j in range(i + 1, len(boxes)):
            l2, t2, r2, b2, s2 = boxes[j]
            ox = min(r1, r2) - max(l1, l2)
            oy = min(b1, b2) - max(t1, t2)
            if ox > 1.0 and oy > 1.0:
                raise HeadroomError(
                    f"{svg_path.name}: text overlap ({ox:.1f}x{oy:.1f}px) between {s1!r} and {s2!r}"
                )

    return len(boxes), min_hr, parity_checked


def main() -> int:
    readme_path = REPO_ROOT / "README.md"
    readme_text = readme_path.read_text("utf-8") if readme_path.is_file() else None
    for p in REQUIRED_SVGS:
        n_txt, min_hr, n_par = check_svg(p, readme_text)
        print(
            f"    {p.name}: OK ({n_txt} texts, min headroom {min_hr * 100:.1f}%, "
            f"README parity tokens: {n_par})"
        )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except HeadroomError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        raise SystemExit(1)

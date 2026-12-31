#!/usr/bin/env python3
"""Public release hygiene and deterministic SVG plate regression tests.

Runs using Python 3 stdlib plus Node's built-in zlib brotli decoder (zero pip
installs) and works on both git checkouts and .git-less archive exports.
"""

from __future__ import annotations

import base64
import importlib.util
import json
import math
import os
import re
import struct
import subprocess
import sys
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ASSETS_DIR = REPO_ROOT / "assets"
FONTS_DIR = ASSETS_DIR / "fonts"
SVG_PLATES = [
    ASSETS_DIR / "architecture-plate.svg",
    ASSETS_DIR / "architecture-plate-dark.svg",
    ASSETS_DIR / "benchmark-plate.svg",
    ASSETS_DIR / "benchmark-plate-dark.svg",
]
BENCH_SVGS = [
    ASSETS_DIR / "benchmark-plate.svg",
    ASSETS_DIR / "benchmark-plate-dark.svg",
]

SKIP_DIRS = {
    ".git",
    "target",
    ".toolchain",
    "node_modules",
    "dist",
    "__pycache__",
    ".pytest_cache",
}
STRICT_TOP_LEVEL_ALLOWLIST = {
    ".gitignore",
    ".gitleaks.toml",
    "Cargo.lock",
    "Cargo.toml",
    "LICENSE",
    "README.md",
    "THIRD_PARTY_NOTICES.md",
    "assets",
    "crates",
    "packages",
    "scripts",
    "vectors",
}
STRICT_RUNTIME_IGNORED = {".git", "target", ".toolchain"}
BINARY_EXTS = {
    ".woff2",
    ".ttf",
    ".otf",
    ".png",
    ".jpg",
    ".jpeg",
    ".webp",
    ".ico",
    ".sqlite",
    ".db",
}

WOFF2_KNOWN_TAGS = [
    "cmap", "head", "hhea", "hmtx", "maxp", "name", "OS/2", "post",
    "cvt ", "fpgm", "glyf", "loca", "prep", "CFF ", "VORG", "EBDT",
    "EBLC", "gasp", "hdmx", "kern", "LTSH", "PCLT", "VDMX", "vhea",
    "vmtx", "BASE", "GDEF", "GPOS", "GSUB", "EBSC", "JSTF", "MATH",
    "CBDT", "CBLC", "COLR", "CPAL", "SVG ", "sbix", "acnt", "avar",
    "bdat", "bloc", "bsln", "cvar", "fdsc", "feat", "fmtx", "fvar",
    "gvar", "hsty", "just", "lcar", "mort", "morx", "opbd", "prop",
    "trak", "Zapf", "Silf", "Glat", "Gloc", "Feat", "Sill",
]

WOFF2_URI_RE = re.compile(r"data:font/woff2;base64,([A-Za-z0-9+/=]+)")
FONT_FACE_RE = re.compile(r"@font-face\s*\{([^}]+)\}", re.DOTALL | re.IGNORECASE)
FAMILY_RE = re.compile(r"font-family:\s*['\"]([^'\"]+)['\"]", re.IGNORECASE)
SHA40_RE = re.compile(r"\b[0-9a-f]{40}\b")
FOUR_PART_VER_RE = re.compile(r"\b\d+\.\d+\.\d+\.\d+\b")
XML_COMMENT_RE = re.compile(r"<!--(.*?)-->", re.DOTALL)

FORBIDDEN_TELEMETRY_PATTERNS = [
    ("1m_load_badge", re.compile(r"1M\s+LOAD", re.IGNORECASE)),
    ("nvme_temp_badge", re.compile(r"NVME:", re.IGNORECASE)),
    ("celsius_symbol", re.compile(r"°C")),
    ("host_load_field", re.compile(r"\bhost_load_1m\b")),
    ("proc_loadavg", re.compile(r"/proc/loadavg")),
]


def read_uint_base128(buf: bytes, pos: int) -> tuple[int, int]:
    accum = 0
    for i in range(5):
        b = buf[pos]
        pos += 1
        if i == 0 and b == 0x80:
            raise ValueError("invalid UIntBase128 leading zero")
        if accum & 0xFE000000:
            raise ValueError("UIntBase128 overflow")
        accum = (accum << 7) | (b & 0x7F)
        if (b & 0x80) == 0:
            return accum, pos
    raise ValueError("UIntBase128 exceeded 5 bytes")


def brotli_decompress(payload: bytes) -> bytes:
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
    return proc.stdout


def extract_woff2_name_records(woff2_bytes: bytes) -> dict[int, list[str]]:
    if len(woff2_bytes) < 48 or woff2_bytes[:4] != b"wOF2":
        raise ValueError("invalid WOFF2 header")
    _flavor, _length, num_tables, _reserved, _total_sfnt, total_comp = struct.unpack_from(
        ">IIHHII", woff2_bytes, 4
    )
    pos = 48
    stream_offset = 0
    name_span: tuple[int, int] | None = None

    for _ in range(num_tables):
        flags = woff2_bytes[pos]
        pos += 1
        tag_idx = flags & 0x3F
        xform_ver = (flags >> 6) & 0x03
        if tag_idx == 63:
            tag = woff2_bytes[pos : pos + 4].decode("ascii")
            pos += 4
        else:
            tag = WOFF2_KNOWN_TAGS[tag_idx]

        orig_len, pos = read_uint_base128(woff2_bytes, pos)
        if tag in ("glyf", "loca"):
            has_xform = xform_ver != 3
        else:
            has_xform = xform_ver != 0

        if has_xform:
            xform_len, pos = read_uint_base128(woff2_bytes, pos)
            entry_len = xform_len
        else:
            entry_len = orig_len

        if tag == "name":
            name_span = (stream_offset, entry_len)
        stream_offset += entry_len

    if name_span is None:
        raise ValueError("WOFF2 missing OpenType name table")

    decompressed = brotli_decompress(woff2_bytes[pos : pos + total_comp])
    n_off, n_len = name_span
    name_tbl = decompressed[n_off : n_off + n_len]
    _fmt, count, str_offset = struct.unpack_from(">HHH", name_tbl, 0)

    records: dict[int, list[str]] = {}
    for i in range(count):
        plat, _enc, _lang, name_id, length, offset = struct.unpack_from(
            ">HHHHHH", name_tbl, 6 + i * 12
        )
        raw_s = name_tbl[str_offset + offset : str_offset + offset + length]
        if plat in (0, 3):
            decoded = raw_s.decode("utf-16-be", errors="replace")
        else:
            decoded = raw_s.decode("latin-1", errors="replace")
        records.setdefault(name_id, []).append(decoded)
    return records


def walk_repo_text_files() -> list[Path]:
    self_path = Path(__file__).resolve()
    files: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(REPO_ROOT):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
        base = Path(dirpath)
        for fname in sorted(filenames):
            if fname == ".git":
                continue
            p = base / fname
            if p.resolve() == self_path:
                continue
            if p.suffix.lower() in BINARY_EXTS:
                continue
            files.append(p)
    return files


class PlateHygieneTest(unittest.TestCase):
    def test_svg_plates_byte_identical_to_generator(self) -> None:
        bench_json = ASSETS_DIR / "benchmark-data.json"
        self.assertTrue(bench_json.is_file(), "assets/benchmark-data.json must be committed")
        data = json.loads(bench_json.read_text("utf-8"))
        self.assertEqual(data.get("platform"), "Linux x86_64")
        self.assertEqual(data.get("crate_version"), "0.2.0")
        self.assertNotIn("host_load_1m", data)
        self.assertNotIn("git_sha", data)
        rust_data = data.get("rust", {})
        self.assertEqual(rust_data.get("platform"), "Linux x86_64")
        self.assertNotIn("host_load_1m", rust_data)
        for key in (
            "delta_snapshot_resume_ms",
            "snapshot_compaction_ms",
            "snapshot_bytes_saved_pct",
            "schema_upcast_ms",
            "saga_rollback_ms",
        ):
            val = rust_data.get(key)
            self.assertIsInstance(val, (int, float), f"missing v0.2 metric {key}")
            self.assertTrue(math.isfinite(val) and val >= 0.0, f"invalid v0.2 metric {key}={val!r}")

        proc = subprocess.run(
            [sys.executable, "-I", "-B", str(REPO_ROOT / "scripts" / "generate_plates.py"), "--check"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"generate_plates.py --check failed:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
        )

    def test_zero_telemetry_and_positive_public_invariants(self) -> None:
        self.assertFalse((REPO_ROOT / ".github").exists(), ".github directory must not exist")

        hits: list[str] = []
        for path in walk_repo_text_files():
            rel = path.relative_to(REPO_ROOT).as_posix()
            text = path.read_text("utf-8", errors="ignore")
            if path.suffix.lower() == ".svg":
                text = WOFF2_URI_RE.sub("data:font/woff2;base64,STRIPPED", text)
            for label, rx in FORBIDDEN_TELEMETRY_PATTERNS:
                if label == "host_load_field" and rel == "crates/checkpoint-fsm-cli/tests/cli_e2e.rs":
                    continue
                if rx.search(text):
                    hits.append(f"{rel}: forbidden pattern {label}")
        self.assertEqual(hits, [], f"unexpected telemetry hits:\n" + "\n".join(hits))

        readme = (REPO_ROOT / "README.md").read_text("utf-8")
        self.assertIn("`Linux x86_64`", readme)
        self.assertIn("`v0.2.0`", readme)
        self.assertIn("THIRD_PARTY_NOTICES.md", readme)
        self.assertIn("Checkpoint Mono", readme)
        self.assertIsNone(SHA40_RE.search(readme), "README.md must not embed 40-hex commit SHAs")

        if os.environ.get("CHECKPOINT_FSM_STRICT_TREE") == "1":
            self.assertFalse((REPO_ROOT / "docs").exists(), "docs directory must not exist in strict tree")
            unexpected = sorted(
                p.name
                for p in REPO_ROOT.iterdir()
                if p.name not in STRICT_TOP_LEVEL_ALLOWLIST and p.name not in STRICT_RUNTIME_IGNORED
            )
            self.assertEqual(unexpected, [], f"unexpected top-level paths in strict tree: {unexpected}")

        for svg_path in SVG_PLATES:
            stripped = WOFF2_URI_RE.sub("data:font/woff2;base64,STRIPPED", svg_path.read_text("utf-8"))
            self.assertIsNone(SHA40_RE.search(stripped), f"{svg_path.name} must not contain 40-hex SHA")
            root = ET.fromstring(stripped)
            style_text = "\n".join((el.text or "") for el in root.iter() if el.tag.endswith("style"))
            self.assertTrue("Checkpoint Mono" in style_text, f"{svg_path.name} <style> must declare Checkpoint Mono")
            self.assertFalse("IBM Plex Mono" in style_text, f"{svg_path.name} <style> must not declare IBM Plex Mono")
            families = [el.attrib.get("font-family", "") for el in root.iter() if el.tag.endswith("text")]
            self.assertIn("Checkpoint Mono", families, f"{svg_path.name} must render text with Checkpoint Mono")
            self.assertNotIn("IBM Plex Mono", families, f"{svg_path.name} must not render text with IBM Plex Mono")
            texts = ["".join(el.itertext()).strip() for el in root.iter() if el.tag.endswith("text")]
            self.assertIn("pb-commits-it", texts, f"{svg_path.name} footer must credit pb-commits-it")

        for svg_path in BENCH_SVGS:
            stripped = WOFF2_URI_RE.sub("data:font/woff2;base64,STRIPPED", svg_path.read_text("utf-8"))
            self.assertIn("LINUX x86_64", stripped, f"{svg_path.name} missing generic platform badge")
            self.assertIn(
                'data-readme-metric="Linux x86_64"',
                stripped,
                f"{svg_path.name} missing Linux x86_64 README parity attribute",
            )

    def test_svg_ofl_metadata_xml_safe_and_no_plex_rfn(self) -> None:
        notices_path = REPO_ROOT / "THIRD_PARTY_NOTICES.md"
        self.assertTrue(notices_path.is_file(), "THIRD_PARTY_NOTICES.md must exist")
        notices = notices_path.read_text("utf-8")
        for required in (
            "Instrument Serif",
            "Inter Tight",
            "Checkpoint Mono",
            "SIL Open Font License",
            "Copyright 2017 IBM Corp.",
        ):
            self.assertIn(required, notices, f"THIRD_PARTY_NOTICES.md missing {required!r}")
        self.assertIsNone(
            FOUR_PART_VER_RE.search(notices),
            "THIRD_PARTY_NOTICES.md must not contain 4-part dotted version strings",
        )

        for fname in (
            "checkpoint-mono-latin-400-normal.woff2",
            "checkpoint-mono-latin-600-normal.woff2",
            "LICENSE-checkpoint-mono.txt",
        ):
            self.assertTrue((FONTS_DIR / fname).is_file(), f"missing assets/fonts/{fname}")

        stale = [p.name for p in FONTS_DIR.iterdir() if "ibm-plex-mono" in p.name.lower()]
        self.assertEqual(stale, [], f"stale unrenamed font files remain: {stale}")

        required_notices = (
            "SIL OPEN FONT LICENSE Version 1.1",
            "Copyright 2017 IBM Corp.",
            "The Inter Project Authors",
            "The Instrument Serif Project Authors",
        )

        for svg_path in SVG_PLATES:
            raw = svg_path.read_text("utf-8")
            for cm in XML_COMMENT_RE.finditer(raw):
                self.assertNotIn("--", cm.group(1), f"{svg_path.name} has invalid -- inside XML comment")

            root = ET.fromstring(raw)
            metadata_els = [el for el in list(root) if el.tag.endswith("metadata")]
            self.assertEqual(len(metadata_els), 1, f"{svg_path.name} must contain one direct <metadata>")
            meta_text = "".join(metadata_els[0].itertext())
            for req in required_notices:
                self.assertIn(req, meta_text, f"{svg_path.name} <metadata> missing {req!r}")

            style_text = "\n".join((el.text or "") for el in root.iter() if el.tag.endswith("style"))
            mono_checked = 0
            for block in FONT_FACE_RE.findall(style_text):
                fam_m = FAMILY_RE.search(block)
                uri_m = WOFF2_URI_RE.search(block)
                self.assertIsNotNone(fam_m)
                self.assertIsNotNone(uri_m)
                family = fam_m.group(1).strip()
                records = extract_woff2_name_records(base64.b64decode(uri_m.group(1)))
                for nid in (1, 3, 4, 6, 16):
                    for val in records.get(nid, []):
                        self.assertNotIn(
                            "plex",
                            val.lower(),
                            f"{svg_path.name} embedded {family} nameID={nid} retains RFN: {val!r}",
                        )
                if family == "Checkpoint Mono":
                    mono_checked += 1
                    self.assertTrue(
                        any("Checkpoint Mono" in v for v in records.get(1, []) + records.get(16, [])),
                        f"{svg_path.name} monospace WOFF2 missing Checkpoint Mono name record",
                    )
                    self.assertTrue(
                        any("Copyright 2017 IBM Corp." in v for v in records.get(0, [])),
                        f"{svg_path.name} monospace WOFF2 must preserve IBM copyright in nameID=0",
                    )
                    self.assertTrue(
                        any("SIL Open Font License" in v for v in records.get(13, [])),
                        f"{svg_path.name} monospace WOFF2 missing SIL OFL description in nameID=13",
                    )
            self.assertEqual(mono_checked, 2, f"{svg_path.name} must embed 2 Checkpoint Mono weights")

    def test_woff2_stdlib_golden_glyph_widths_and_fail_closed(self) -> None:
        mod_path = REPO_ROOT / "scripts" / "check_svg_headroom.py"
        spec = importlib.util.spec_from_file_location("check_svg_headroom", mod_path)
        self.assertIsNotNone(spec)
        self.assertIsNotNone(spec.loader)
        mod = importlib.util.module_from_spec(spec)
        sys.modules["check_svg_headroom"] = mod
        spec.loader.exec_module(mod)

        golden = [
            ("instrument-serif-latin-400-normal.woff2", "checkpoint-fsm-rs", 34.0, 0.0, 222.496),
            ("checkpoint-mono-latin-600-normal.woff2", "KERNEL v0.2.0  |  SCHEMA v2  |  MIT", 11.0, 0.0, 231.0),
            ("checkpoint-mono-latin-600-normal.woff2", "01  ALGEBRAIC REDUCER", 11.0, 0.6, 150.6),
            ("checkpoint-mono-latin-400-normal.woff2", "checkpoint-fsm-rs v0.2.0", 10.5, 0.0, 151.2),
            (
                "inter-tight-latin-400-normal.woff2",
                "Zero-Bloat Typed Finite-State & Event-Sourced Workflow Kernel",
                14.0,
                0.0,
                386.818359375,
            ),
            (
                "inter-tight-latin-600-normal.woff2",
                "Measured Footprint & CPU Performance",
                13.0,
                0.0,
                233.96826171875,
            ),
        ]
        loaded_fonts: dict[str, object] = {}
        for fname, sample, size, ls, expected_px in golden:
            if fname not in loaded_fonts:
                loaded_fonts[fname] = mod.parse_woff2_metrics((FONTS_DIR / fname).read_bytes())
            measured = mod.measure_text_px(loaded_fonts[fname], sample, size, ls)
            self.assertAlmostEqual(
                measured,
                expected_px,
                places=4,
                msg=f"golden width mismatch for {fname} {sample!r}",
            )

        # Fail-closed bounds checks on truncated/corrupt WOFF2 and missing glyphs.
        valid_raw = (FONTS_DIR / "checkpoint-mono-latin-400-normal.woff2").read_bytes()
        for bad in (b"", b"NOPE" + b"\x00" * 60, valid_raw[:64], valid_raw[:120]):
            with self.assertRaises(mod.HeadroomError):
                mod.parse_woff2_metrics(bad)
        with self.assertRaises(mod.HeadroomError):
            mod.measure_text_px(loaded_fonts["checkpoint-mono-latin-400-normal.woff2"], "\u2603", 12.0)


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Generate light and dark SVG technical plates with inline OFL WOFF2 fonts
from real measured `scripts/benchmark_comparison.sh` JSON output."""

from __future__ import annotations

import argparse
import base64
import difflib
import html
import json
import re
import sys
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape as xml_escape

REPO_ROOT = Path(__file__).resolve().parents[1]
FONTS_DIR = REPO_ROOT / "assets" / "fonts"
ASSETS_DIR = REPO_ROOT / "assets"

MONO_FONT = "Checkpoint Mono"

FONT_SPECS = [
    ("Instrument Serif", 400, "instrument-serif-latin-400-normal.woff2"),
    ("Inter Tight", 400, "inter-tight-latin-400-normal.woff2"),
    ("Inter Tight", 600, "inter-tight-latin-600-normal.woff2"),
    (MONO_FONT, 400, "checkpoint-mono-latin-400-normal.woff2"),
    (MONO_FONT, 600, "checkpoint-mono-latin-600-normal.woff2"),
]

LICENSE_FILES = [
    "LICENSE-instrument-serif.txt",
    "LICENSE-inter-tight.txt",
    "LICENSE-checkpoint-mono.txt",
]

WOFF2_URI_RE = re.compile(r"data:font/woff2;base64,[A-Za-z0-9+/=]+")

THEMES: dict[str, dict[str, str]] = {
    "light": {
        "bg": "#EDEBE6",
        "card": "#F6F4EF",
        "card_alt": "#E5E2DA",
        "ink": "#1B1B22",
        "muted": "#52525E",
        "rule": "#C7C2B6",
        "cyan": "#1F3FA8",
        "cyan_tint": "#DCE3F6",
        "cyan_mid": "#4E6CCF",
        "verm": "#D8432A",
        "verm_tint": "#F5DDD8",
        "neutral_bar": "#8B887E",
    },
    "dark": {
        "bg": "#0A1834",
        "card": "#102348",
        "card_alt": "#152D5C",
        "ink": "#E9E6DD",
        "muted": "#A3B3D0",
        "rule": "#2C477D",
        "cyan": "#6E98FF",
        "cyan_tint": "#183366",
        "cyan_mid": "#4E78E0",
        "verm": "#EE5C40",
        "verm_tint": "#3B2129",
        "neutral_bar": "#5B7199",
    },
}


def build_font_style() -> str:
    blocks = []
    for family, weight, filename in FONT_SPECS:
        b64 = base64.b64encode((FONTS_DIR / filename).read_bytes()).decode("ascii")
        blocks.append(
            f"@font-face {{font-family:'{family}';font-style:normal;font-weight:{weight};"
            f"src:url('data:font/woff2;base64,{b64}') format('woff2');}}"
        )
    return "\n".join(blocks)


def build_ofl_metadata() -> str:
    parts = ["Bundled SIL Open Font License 1.1 Notices"]
    for filename in LICENSE_FILES:
        text = (FONTS_DIR / filename).read_text("utf-8").strip()
        parts.append(f"=== {filename} ===\n{text}")
    joined = "\n\n".join(parts)
    return f"<metadata>\n{xml_escape(joined)}\n</metadata>"


def esc(text: str) -> str:
    return html.escape(text, quote=True)


def txt(
    x: float,
    y: float,
    content: str,
    *,
    family: str = "Inter Tight",
    weight: int = 400,
    size: float = 12.0,
    fill: str,
    max_width: float,
    anchor: str = "start",
    letter_spacing: float = 0.0,
    readme_metric: str | None = None,
) -> str:
    extra = f' letter-spacing="{letter_spacing:.2f}px"' if letter_spacing else ""
    if readme_metric is not None:
        extra += f' data-readme-metric="{esc(readme_metric)}"'
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="{esc(family)}" font-weight="{weight}" '
        f'font-size="{size:.1f}px" fill="{fill}" text-anchor="{anchor}" '
        f'data-max-width="{max_width:.1f}"{extra}>{esc(content)}</text>'
    )


def arrow_h(x1: float, y: float, x2: float, color: str) -> list[str]:
    return [
        f'<line x1="{x1:.1f}" y1="{y:.1f}" x2="{x2 - 6:.1f}" y2="{y:.1f}" stroke="{color}" stroke-width="1.5"/>',
        f'<polygon points="{x2:.1f},{y:.1f} {x2 - 8:.1f},{y - 4.5:.1f} {x2 - 8:.1f},{y + 4.5:.1f}" fill="{color}"/>',
    ]


def svg_wrap(width: int, height: int, ofl_metadata: str, font_css: str, body: list[str]) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        f'width="{width}" height="{height}" role="img">\n'
        f"{ofl_metadata}\n"
        f"<defs><style>\n{font_css}\n</style></defs>\n"
        + "\n".join(body)
        + "\n</svg>\n"
    )


def render_architecture(theme_name: str, ofl_metadata: str, font_css: str, data: dict[str, Any]) -> str:
    t = THEMES[theme_name]
    rs_loc = f'{data["loc_breakdown"]["rust_core"]["physical_lines"]:,} LOC'
    b: list[str] = [
        f'<rect x="0" y="0" width="1200" height="640" fill="{t["bg"]}"/>',
        f'<rect x="20" y="20" width="1160" height="600" fill="none" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(44, 64, "checkpoint-fsm-rs", family="Instrument Serif", size=34, fill=t["ink"], max_width=340),
        txt(
            44,
            88,
            "Zero-Bloat Typed Finite-State & Event-Sourced Workflow Kernel",
            size=14,
            fill=t["muted"],
            max_width=640,
        ),
        f'<rect x="786" y="34" width="370" height="62" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(802, 57, "KERNEL v0.2.0  |  SCHEMA v2  |  MIT", family=MONO_FONT, weight=600, size=11, fill=t["cyan"], max_width=338),
        txt(802, 80, f"RUST 1.89+ ({rs_loc})  +  NODE 24 TS (0 DEPS)", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=338),
        f'<line x1="40" y1="108" x2="1160" y2="108" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(
            44,
            134,
            "01  ALGEBRAIC REDUCER & TWO-PHASE CRASH-SAFE SQLITE OUTBOX",
            family=MONO_FONT,
            weight=600,
            size=11,
            fill=t["cyan"],
            max_width=620,
            letter_spacing=0.6,
        ),
    ]

    cards = [
        ("1. Pure Typed Step", "step(S, Ev) -> (S', Vec<Ef>)", "TypedMachine + runtime edges", "Fwd+rev graph cycle check", t["cyan"]),
        ("2. Tx 1-2 WAL Outbox", "BEGIN IMMEDIATE · SYNC=FULL", "SHA-256 chain + delta snaps", "FIFO CAS pending->dispatched", t["cyan"]),
        ("3. Idempotent Effect", "SHA-256 idempotency_key", "Pre-dispatch integer budget gate", "Tx 3 commits completed outcome", t["cyan"]),
        ("4. Tx 4 Fold & Halt", "Pure effects_hash preserved", "Atomic applied_seq + budget check", "Cancels pending on halt/term", t["verm"]),
    ]
    cx = 44.0
    for idx, (title, mono, line1, line2, accent) in enumerate(cards):
        b.extend([
            f'<rect x="{cx:.1f}" y="148" width="256" height="126" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
            f'<rect x="{cx:.1f}" y="148" width="256" height="4" fill="{accent}"/>',
            txt(cx + 14, 176, title, weight=600, size=14, fill=t["ink"], max_width=228),
            txt(cx + 14, 202, mono, family=MONO_FONT, size=10.5, fill=accent, max_width=228),
            txt(cx + 14, 228, line1, size=12, fill=t["muted"], max_width=228),
            txt(cx + 14, 252, line2, size=12, fill=t["muted"], max_width=228),
        ])
        if idx < 3:
            b.extend(arrow_h(cx + 260, 211, cx + 284, t["cyan"]))
        cx += 288.0

    b.append(
        txt(
            44,
            306,
            "02  REAL OS SIGKILL RECOVERY (7 RUNNER + 3 COMPACTION CUTPOINTS)",
            family=MONO_FONT,
            weight=600,
            size=11,
            fill=t["cyan"],
            max_width=660,
            letter_spacing=0.6,
        )
    )

    cutpoints = [
        ("Cut 1 · Mid Tx 1", "Uncommitted rollback", "WAL discards; safe retry", t["card"], t["cyan"]),
        ("Cut 2 · Post Tx 1", "Row status = pending", "Resume dispatches FIFO", t["card_alt"], t["cyan"]),
        ("Cut 3a/3b · Mid Effect", "Row status = dispatched", "Same key dedupes (cnt=1)", t["cyan_tint"], t["cyan"]),
        ("Cut 3c · Fail-Closed", "Ambiguous dispatch", "Halts halted_ambiguous", t["verm_tint"], t["verm"]),
        ("Cut 4 & 5 · Post Tx 3/4", "Completed / applied_seq", "Folds outcome; 0 re-exec", t["card"], t["cyan"]),
    ]
    kx = 44.0
    kw = 222.4
    for title, state_s, rec_s, bg_c, acc in cutpoints:
        b.extend([
            f'<rect x="{kx:.1f}" y="320" width="{kw:.1f}" height="82" fill="{bg_c}" stroke="{t["rule"]}" stroke-width="1"/>',
            txt(kx + kw / 2, 344, title, weight=600, size=12, fill=t["ink"], max_width=kw - 16, anchor="middle"),
            txt(kx + kw / 2, 366, state_s, family=MONO_FONT, weight=600, size=10.5, fill=acc, max_width=kw - 16, anchor="middle"),
            txt(kx + kw / 2, 388, rec_s, size=11.5, fill=t["muted"], max_width=kw - 16, anchor="middle"),
        ])
        kx += kw

    b.append(
        txt(
            44,
            434,
            "03  BRANCHING, SAGA COMPENSATION & RUST <-> TYPESCRIPT v1/v2 PARITY",
            family=MONO_FONT,
            weight=600,
            size=11,
            fill=t["cyan"],
            max_width=760,
            letter_spacing=0.6,
        )
    )

    # Left: branch DAG diagram
    b.extend([
        f'<rect x="44" y="448" width="664" height="122" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
        # main trunk line
        f'<line x1="126" y1="484" x2="538" y2="484" stroke="{t["cyan"]}" stroke-width="2"/>',
        # fork curve from seq 1 (x=240) to ts-fork (y=536)
        f'<path d="M 240 484 C 280 484, 286 536, 336 536 L 538 536" fill="none" stroke="{t["verm"]}" stroke-width="2" stroke-dasharray="5 3"/>',
        txt(62, 488, "main", family=MONO_FONT, weight=600, size=11, fill=t["cyan"], max_width=56),
        txt(62, 540, "ts-fork", family=MONO_FONT, weight=600, size=11, fill=t["verm"], max_width=70),
    ])
    for sx, lbl in [(126, "s0"), (240, "s1 (LCA)"), (392, "s2"), (538, "s3")]:
        b.append(f'<circle cx="{sx}" cy="484" r="6" fill="{t["cyan"]}"/>')
        b.append(txt(sx, 469, lbl, family=MONO_FONT, size=10, fill=t["muted"], max_width=88, anchor="middle"))
    for sx, lbl in [(392, "s2' (TS)"), (538, "s3' (TS)")]:
        b.append(f'<circle cx="{sx}" cy="536" r="6" fill="{t["verm"]}"/>')
        b.append(txt(sx, 557, lbl, family=MONO_FONT, size=10, fill=t["verm"], max_width=88, anchor="middle"))
    b.append(txt(564, 488, "Rust CLI writes", size=11.5, fill=t["ink"], max_width=132))
    b.append(txt(564, 540, "Node 24 forks", size=11.5, fill=t["ink"], max_width=132))

    # Right: cross-language parity invariants card
    b.extend([
        f'<rect x="728" y="448" width="428" height="122" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(744, 474, "Shared Wire & Integrity Contract (v1 & v2)", weight=600, size=13, fill=t["ink"], max_width=396),
        txt(744, 498, "RFC 8785 UTF-16 · v1/v2 schema · single-hop deltas", family=MONO_FONT, size=10.5, fill=t["cyan"], max_width=396),
        txt(744, 522, "Fail-closed schema binding + read-only v1->v2 upcast", size=12, fill=t["muted"], max_width=396),
        txt(744, 546, "Journaled LIFO sagas · trace-diff/viz · 0-mutation check", size=12, fill=t["muted"], max_width=396),
    ])

    # Footer
    b.extend([
        f'<line x1="40" y1="586" x2="1160" y2="586" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(44, 608, "checkpoint-fsm-rs v0.2.0  ·  MIT License  ·  Zero External Runtime Services", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=640),
        txt(1156, 608, "pb-commits-it", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=140, anchor="end"),
    ])
    return svg_wrap(1200, 640, ofl_metadata, font_css, b)


def render_benchmark(theme_name: str, ofl_metadata: str, font_css: str, data: dict[str, Any]) -> str:
    t = THEMES[theme_name]
    r = data["rust"]
    ts = data["typescript"]
    lg = data["langgraph_baseline"]
    loc = data["loc_breakdown"]
    rat = data["ratios"]

    lg_mb = f'{lg["site_packages_bytes"] / 1_000_000:.2f} MB'
    rs_mib = f'{r["binary_size_bytes"] / (1024 * 1024):.2f} MiB'
    ts_kb = f'{ts["dist_bytes"] / 1000:.1f} KB'
    lg_loc_s = f'{lg["site_packages_py_lines"]:,} LOC'
    rs_loc_s = f'{loc["rust_core"]["physical_lines"]:,} LOC'
    ts_loc_s = f'{loc["ts_core"]["physical_lines"]:,} LOC'
    lg_imp_s = f'{lg["cold_import_ms"]:.1f} ms'
    ts_imp_s = f'{ts["cold_import_ms"]:.2f} ms'
    imp_ratio = f'{lg["cold_import_ms"] / max(0.01, ts["cold_import_ms"]):.1f}x'
    full_cps_s = f'{r["append_full_commits_per_sec"]:,.1f}/s'
    norm_cps_s = f'{r["append_normal_commits_per_sec"]:,.1f}/s'
    replay_sps_s = f'{r["pure_replay_steps_per_sec"]:,.0f} steps/s'
    snap_ms_s = f'{r["snapshot_resume_ms"]:.3f} ms'
    delta_ms_s = f'{r["delta_snapshot_resume_ms"]:.3f} ms'
    compact_ms_s = f'{r["snapshot_compaction_ms"]:.2f} ms'
    saved_pct_tok = f'{r["snapshot_bytes_saved_pct"]:.2f}%'
    saved_pct_big = f'{saved_pct_tok} saved'
    upcast_ms_s = f'{r["schema_upcast_ms"]:.2f} ms'
    saga_ms_s = f'{r["saga_rollback_ms"]:.3f} ms'
    fork_ms_s = f'{r["branch_fork_ms"]:.3f} ms'
    diff_ms_s = f'{r["branch_diff_ms"]:.3f} ms'
    h100_rs_s = f'{r["hundred_step_full_ms"]:.2f} ms'
    h100_ts_s = f'{ts["hundred_step_full_ms"]:.2f} ms'
    h100_lg_s = f'{lg["hundred_step_full_ms"]:.2f} ms'
    h100_ratio = rat["rust_100step_full_speedup_vs_langgraph_x"]
    h100_x_s = f'{h100_ratio:.1f}x'
    c_max = max(lg["hundred_step_full_ms"], ts["hundred_step_full_ms"], r["hundred_step_full_ms"], 1e-6)
    rust_c_lbl = f"Rust Core ({h100_x_s} faster)" if h100_ratio >= 1.0 else "Rust Core (SQLite WAL)"
    platform = str(data.get("platform") or "Linux x86_64")
    platform_parts = platform.split()
    platform_badge = (
        " ".join([platform_parts[0].upper(), *platform_parts[1:]])
        if platform_parts
        else "LINUX x86_64"
    )
    lg_ver = lg["versions"].get("langgraph", "1.x")
    ts_x_s = f'{rat["ts_dist_vs_langgraph_site_packages_x"]:.1f}x'
    rs_loc_x_s = f'{rat["rust_core_loc_vs_langgraph_site_py_loc_x"]:.1f}x'
    ts_loc_x_s = f'{rat["ts_core_loc_vs_langgraph_site_py_loc_x"]:.1f}x'
    rs_bin_x_s = f'{rat["rust_bin_vs_langgraph_site_packages_x"]:.1f}x'

    b: list[str] = [
        f'<rect x="0" y="0" width="1200" height="640" fill="{t["bg"]}"/>',
        f'<rect x="20" y="20" width="1160" height="600" fill="none" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(44, 64, "Measured Footprint & CPU Performance", family="Instrument Serif", size=34, fill=t["ink"], max_width=560),
        txt(
            44,
            88,
            f"Same-Host ext4 NVMe SQLite WAL Benchmarks vs LangGraph {lg_ver} (GPU: not measured)",
            size=14,
            fill=t["muted"],
            max_width=690,
        ),
        f'<rect x="786" y="34" width="370" height="62" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(802, 57, f"WORKFLOW: {r['steps']:,} STEPS  |  {platform_badge}", family=MONO_FONT, weight=600, size=11, fill=t["cyan"], max_width=338, readme_metric=platform),
        txt(802, 80, f"BASELINE: LANGGRAPH {lg_ver} ({lg['installed_packages']} PKGS)", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=338, readme_metric=lg_ver),
        f'<line x1="40" y1="108" x2="1160" y2="108" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(44, 134, "01  FOOTPRINT COMPARISON (ZERO-BASED LINEAR BARS, LOWER IS BETTER)", family=MONO_FONT, weight=600, size=11, fill=t["cyan"], max_width=564, letter_spacing=0.6),
        txt(634, 134, "02  KERNEL APPEND, REPLAY & BRANCH LATENCY (EXT4 NVME)", family=MONO_FONT, weight=600, size=11, fill=t["cyan"], max_width=522, letter_spacing=0.6),
    ]

    # Left panel container
    b.append(f'<rect x="44" y="148" width="564" height="422" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>')

    groups = [
        (
            "A. Unpacked Install Size (linear from 0 B)",
            174,
            [
                (f"LangGraph {lg_ver} ({lg['installed_packages']} pkgs)", lg["site_packages_bytes"], lg["site_packages_bytes"], lg_mb, lg_mb, t["neutral_bar"]),
                (f"Rust CLI + SQLite ({rs_bin_x_s} smaller)", r["binary_size_bytes"], lg["site_packages_bytes"], rs_mib, rs_mib, t["cyan"]),
                (f"TS Core 0 deps ({ts_x_s} smaller)", ts["dist_bytes"], lg["site_packages_bytes"], ts_kb, ts_kb, t["verm"]),
            ],
        ),
        (
            "B. Runtime Source Size (physical LOC, linear from 0)",
            312,
            [
                ("LangGraph runtime site-packages", lg["site_packages_py_lines"], lg["site_packages_py_lines"], lg_loc_s, lg_loc_s, t["neutral_bar"]),
                (f"Rust core kernel ({rs_loc_x_s} smaller)", loc["rust_core"]["physical_lines"], lg["site_packages_py_lines"], rs_loc_s, rs_loc_s, t["cyan"]),
                (f"TS core kernel ({ts_loc_x_s} smaller)", loc["ts_core"]["physical_lines"], lg["site_packages_py_lines"], ts_loc_s, ts_loc_s, t["verm"]),
            ],
        ),
        (
            "C. 100-Step Durable SQLite WAL Run (synchronous=FULL, ms)",
            450,
            [
                (f"LangGraph {lg_ver} (SQLite WAL)", lg["hundred_step_full_ms"], c_max, h100_lg_s, h100_lg_s, t["neutral_bar"]),
                ("TS Core (node:sqlite, 0 deps)", ts["hundred_step_full_ms"], c_max, h100_ts_s, h100_ts_s, t["verm"]),
                (rust_c_lbl, r["hundred_step_full_ms"], c_max, h100_rs_s, h100_rs_s, t["cyan"]),
            ],
        ),
    ]

    for g_title, gy, rows in groups:
        b.append(txt(62, gy, g_title, weight=600, size=12, fill=t["ink"], max_width=520))
        ry = gy + 14
        for lbl, val, mx, val_txt, rm_tok, col in rows:
            bw = max(4.0, min(204.0, (val / max(mx, 1e-6)) * 204.0))
            b.append(txt(62, ry + 14, lbl, size=11, fill=t["muted"], max_width=210))
            b.append(f'<rect x="280" y="{ry + 2:.1f}" width="204.0" height="16" rx="2" fill="{t["card_alt"]}"/>')
            b.append(f'<rect x="280" y="{ry + 2:.1f}" width="{bw:.1f}" height="16" rx="2" fill="{col}"/>')
            b.append(txt(592, ry + 14, val_txt, family=MONO_FONT, weight=600, size=10.5, fill=t["ink"], max_width=98, anchor="end", readme_metric=rm_tok))
            ry += 30

    # Right panel: 6 crisp instrument metric tiles (2 columns x 3 rows) + kill-9 strip
    tiles = [
        (
            f"WAL Append (FULL, n={r['append_full_iters']})",
            full_cps_s,
            f"med {r['append_full_median_ms']:.3f} ms · p95 {r['append_full_p95_ms']:.3f} ms",
            t["cyan"],
            full_cps_s,
        ),
        (
            f"WAL Append (NORMAL, n={r['append_normal_iters']})",
            norm_cps_s,
            f"med {r['append_normal_median_ms']:.3f} ms · p95 {r['append_normal_p95_ms']:.3f} ms",
            t["cyan"],
            norm_cps_s,
        ),
        (
            f"Full Replay ({r['steps']:,} steps)",
            replay_sps_s,
            f"{r['full_replay_ms']:.2f} ms SHA-256 audit (med, n=3)",
            t["cyan"],
            replay_sps_s,
        ),
        (
            "Snapshot & Delta Resume",
            snap_ms_s,
            f"delta {delta_ms_s} · fork {fork_ms_s}",
            t["verm"],
            snap_ms_s,
        ),
        (
            "Delta Compaction (v2)",
            saved_pct_big,
            f"{compact_ms_s} (625 full -> 2 + deltas)",
            t["cyan"],
            saved_pct_tok,
        ),
        (
            "Upcast & Saga Rollback",
            upcast_ms_s,
            f"1k v1->v2 · saga LIFO {saga_ms_s}",
            t["cyan"],
            upcast_ms_s,
        ),
    ]
    for idx, (label, big, sub, acc, rm) in enumerate(tiles):
        col = idx % 2
        row = idx // 2
        tx = 634.0 + col * 268.0
        ty = 148.0 + row * 108.0
        b.extend([
            f'<rect x="{tx:.1f}" y="{ty:.1f}" width="254" height="94" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
            f'<rect x="{tx:.1f}" y="{ty:.1f}" width="4" height="94" fill="{acc}"/>',
            txt(tx + 16, ty + 24, label, family=MONO_FONT, weight=600, size=10.5, fill=t["muted"], max_width=224),
            txt(tx + 16, ty + 54, big, family=MONO_FONT, weight=600, size=19, fill=t["ink"], max_width=224, readme_metric=rm),
            txt(tx + 16, ty + 78, sub, size=11, fill=t["muted"], max_width=224),
        ])

    # Bottom right summary card: Kill-9, Diff & RSS
    rss_rs_mib = f'{(r["peak_rss_kib"] or 0) / 1024:.1f} MiB'
    rss_lg_mib = f'{lg["peak_rss_kib"] / 1024:.1f} MiB'
    b.extend([
        f'<rect x="634" y="472" width="522" height="98" rx="3" fill="{t["card"]}" stroke="{t["rule"]}" stroke-width="1"/>',
        f'<rect x="634" y="472" width="522" height="4" fill="{t["verm"]}"/>',
        txt(650, 500, "SIGKILL Recovery, LCA Diff, Cold Import & Memory", weight=600, size=13, fill=t["ink"], max_width=490),
        txt(650, 526, f"Kill-9: 10/10 (7+3) · Diff: {diff_ms_s} · TS: {ts_imp_s} ({imp_ratio})", family=MONO_FONT, weight=600, size=10.5, fill=t["cyan"], max_width=490, readme_metric=ts_imp_s),
        txt(650, 552, f"Peak RSS: {rss_rs_mib} Rust vs {rss_lg_mib} LangGraph ({rat['rust_rss_vs_langgraph_x']:.1f}x lower) · GPU: not measured", size=11.5, fill=t["muted"], max_width=490, readme_metric=rss_rs_mib),
    ])

    # Footer
    b.extend([
        f'<line x1="40" y1="586" x2="1160" y2="586" stroke="{t["rule"]}" stroke-width="1"/>',
        txt(44, 608, "checkpoint-fsm-rs v0.2.0  ·  Reproduce: ./scripts/benchmark_comparison.sh  ·  GPU: not measured", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=760),
        txt(1156, 608, "pb-commits-it", family=MONO_FONT, size=10.5, fill=t["muted"], max_width=140, anchor="end"),
    ])
    return svg_wrap(1200, 640, ofl_metadata, font_css, b)


def elide_woff2(svg_text: str) -> list[str]:
    return WOFF2_URI_RE.sub("data:font/woff2;base64,ELIDED", svg_text).splitlines(keepends=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--bench-json",
        default=str(ASSETS_DIR / "benchmark-data.json"),
        help="Path to JSON from scripts/benchmark_comparison.sh (default: assets/benchmark-data.json)",
    )
    ap.add_argument(
        "--check",
        action="store_true",
        help="Verify committed SVG plates match generator output byte-for-byte without writing files",
    )
    args = ap.parse_args()
    data = json.loads(Path(args.bench_json).read_text("utf-8"))
    font_css = build_font_style()
    ofl_metadata = build_ofl_metadata()

    rendered: list[tuple[str, str]] = [
        ("architecture-plate.svg", render_architecture("light", ofl_metadata, font_css, data)),
        ("architecture-plate-dark.svg", render_architecture("dark", ofl_metadata, font_css, data)),
        ("benchmark-plate.svg", render_benchmark("light", ofl_metadata, font_css, data)),
        ("benchmark-plate-dark.svg", render_benchmark("dark", ofl_metadata, font_css, data)),
    ]

    if args.check:
        mismatches = 0
        for filename, expected_text in rendered:
            path = ASSETS_DIR / filename
            expected_bytes = expected_text.encode("utf-8")
            if not path.is_file():
                print(f"DRIFT: missing {path}", file=sys.stderr)
                mismatches += 1
                continue
            actual_bytes = path.read_bytes()
            if actual_bytes != expected_bytes:
                mismatches += 1
                diff_lines = list(
                    difflib.unified_diff(
                        elide_woff2(actual_bytes.decode("utf-8", errors="replace")),
                        elide_woff2(expected_text),
                        fromfile=f"committed/assets/{filename}",
                        tofile=f"generated/assets/{filename}",
                        n=2,
                    )
                )
                print(f"DRIFT: assets/{filename} differs from generator output", file=sys.stderr)
                for line in diff_lines[:60]:
                    sys.stderr.write(line)
                if len(diff_lines) > 60:
                    print(f"... ({len(diff_lines) - 60} more diff lines truncated)", file=sys.stderr)
        if mismatches:
            return 1
        print("OK: 4 light/dark SVG plates match generator byte-for-byte")
        return 0

    ASSETS_DIR.mkdir(parents=True, exist_ok=True)
    for filename, content in rendered:
        (ASSETS_DIR / filename).write_text(content, "utf-8")
    print("Generated 4 light/dark SVG plates in assets/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

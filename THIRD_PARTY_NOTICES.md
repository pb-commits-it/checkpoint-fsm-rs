# Third-Party Notices

`checkpoint-fsm-rs` is licensed under the MIT License — see [`LICENSE`](LICENSE).

This repository bundles subsetted webfont binaries (for offline SVG documentation plates) and declares third-party Rust and TypeScript dependencies under their respective licenses below.

---

## Bundled Fonts (SIL Open Font License 1.1)

The self-contained SVG plates in `assets/*.svg` embed Latin-subsetted WOFF2 fonts stored under `assets/fonts/`. Full verbatim SIL Open Font License 1.1 notices and copyright statements are distributed both in `assets/fonts/LICENSE-*.txt` and inside the XML `<metadata>` element of every generated SVG plate.

1. **`Instrument Serif`** (`assets/fonts/instrument-serif-latin-400-normal.woff2`)
   - Copyright: `Copyright 2022 The Instrument Serif Project Authors (https://github.com/Instrument/instrument-serif)`
   - License: SIL Open Font License 1.1 — see [`assets/fonts/LICENSE-instrument-serif.txt`](assets/fonts/LICENSE-instrument-serif.txt)
   - Upstream Reserved Font Name: none declared.

2. **`Inter Tight`** (`assets/fonts/inter-tight-latin-400-normal.woff2`, `assets/fonts/inter-tight-latin-600-normal.woff2`)
   - Copyright: `Copyright 2022 The Inter Project Authors (https://github.com/rsms/inter-tight)`
   - License: SIL Open Font License 1.1 — see [`assets/fonts/LICENSE-inter-tight.txt`](assets/fonts/LICENSE-inter-tight.txt)
   - Upstream Reserved Font Name: none declared.

3. **`Checkpoint Mono`** (`assets/fonts/checkpoint-mono-latin-400-normal.woff2`, `assets/fonts/checkpoint-mono-latin-600-normal.woff2`)
   - Copyright: `Copyright 2017 IBM Corp. All rights reserved.`
   - License: SIL Open Font License 1.1 — see [`assets/fonts/LICENSE-checkpoint-mono.txt`](assets/fonts/LICENSE-checkpoint-mono.txt)
   - Modification & Reserved Font Name notice: `Checkpoint Mono` is a Latin-subsetted Modified Version derived from IBM Plex Mono, renamed per SIL OFL 1.1 Section 3 so it does not use the upstream Reserved Font Name (`Plex`) or imply endorsement by IBM Corp. (Section 4).

---

## Direct Rust Runtime Dependencies (`crates/checkpoint-fsm/Cargo.toml`)

Exact locked versions are pinned in [`Cargo.lock`](Cargo.lock).

| Crate | Version | License | Notes |
|---|---|---|---|
| `rusqlite` | `0.44.0` | `MIT` | Built with `bundled` feature (`libsqlite3-sys` `0.41.0`, `MIT`, bundling SQLite which is in the Public Domain) |
| `serde` | `1.0.230` | `MIT OR Apache-2.0` | Serialization traits and derive macros |
| `serde_json` | `1.0.157` | `MIT OR Apache-2.0` | JSON parsing and serialization |
| `sha2` | `0.10.9` | `MIT OR Apache-2.0` | SHA-256 hash chain and idempotency keys |
| `thiserror` | `2.0.24` | `MIT OR Apache-2.0` | Typed error definitions |

Dev-only Rust test dependencies (`proptest` `1.12.0`, `tempfile` `3.27.0`) are licensed under `MIT OR Apache-2.0` and are not linked into release binaries.

---

## TypeScript Package Dependencies (`packages/checkpoint-fsm-ts/package.json`)

- **Runtime dependencies (`dependencies`):** none (`0` runtime dependencies; uses Node.js built-in `node:sqlite`).
- **Development dependencies (`devDependencies`, pinned in `packages/checkpoint-fsm-ts/package-lock.json`):**

| Package | Version | License |
|---|---|---|
| `typescript` | `5.9.3` | `Apache-2.0` |
| `@types/node` | `24.19.5` | `MIT` |

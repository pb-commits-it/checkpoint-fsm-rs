#!/usr/bin/env bash
set -euo pipefail

if [ -d "${HOME:-}/.cargo/bin" ]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi
if [ -d "${HOME:-}/.local/bin" ]; then
  export PATH="${HOME}/.local/bin:${PATH}"
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if [ -d "${ROOT}/.github/workflows" ]; then
  echo "FAIL: .github/workflows must not exist (local CI only)" >&2
  exit 1
fi

export PATH="${ROOT}/.toolchain/bin:${PATH}"
"${ROOT}/scripts/install_toolchain.sh" security
GITLEAKS="${ROOT}/.toolchain/bin/gitleaks"
CARGO_AUDIT="${ROOT}/.toolchain/bin/cargo-audit"

echo "==> [security] gitleaks git history scan"
"${GITLEAKS}" git --redact --exit-code 1 --no-banner "${ROOT}"

echo "==> [security] gitleaks working-tree scan"
"${GITLEAKS}" dir --redact --exit-code 1 --no-banner "${ROOT}"

if [ -d "${ROOT}/assets" ]; then
  echo "==> [security] gitleaks scan of WOFF2-stripped SVG plates"
  SVG_TMP="$(mktemp -d)"
  trap 'rm -rf "${SVG_TMP}"' EXIT
  python3 -I -B - "${ROOT}/assets" "${SVG_TMP}" <<'PY'
import re, sys
from pathlib import Path
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
for p in sorted(src.glob("*.svg")):
    stripped = re.sub(r"data:font/woff2;base64,[A-Za-z0-9+/=]+", "data:font/woff2;base64,STRIPPED", p.read_text("utf-8"))
    (dst / (p.stem + ".xml")).write_text(stripped, "utf-8")
PY
  (cd "${SVG_TMP}" && "${GITLEAKS}" dir --redact --exit-code 1 --no-banner .)
fi

echo "==> [security] cargo audit"
AUDIT_ARGS=(audit)
if [ "${CARGO_NET_OFFLINE:-}" = "true" ] || [ "${CARGO_AUDIT_NO_FETCH:-}" = "1" ]; then
  AUDIT_ARGS+=(--no-fetch)
fi
if [ -n "${CARGO_AUDIT_DB:-}" ]; then
  AUDIT_ARGS+=(--db "${CARGO_AUDIT_DB}")
fi
"${CARGO_AUDIT}" "${AUDIT_ARGS[@]}"

if [ -f "${ROOT}/packages/checkpoint-fsm-ts/package.json" ]; then
  echo "==> [security] npm audit (--omit=dev --audit-level=high)"
  (
    cd "${ROOT}/packages/checkpoint-fsm-ts"
    npm audit --omit=dev --audit-level=high
  )
fi

echo "==> [security] static key-header & offline-asset check"
python3 -I -B - "${ROOT}" <<'PY'
import re
import subprocess
import sys
from pathlib import Path

root = Path(sys.argv[1]).resolve()
binary_exts = {".png", ".jpg", ".jpeg", ".webp", ".woff2", ".ttf", ".ico"}
key_re = re.compile(r"BEGIN (?:OPENSSH|RSA|EC|DSA|PGP|PRIVATE) .*KEY")
ext_url_re = re.compile(r"(?:url\(\s*['\"]?(?:https?:)?//|href=['\"](?:https?:)?//|@import\s+)", re.IGNORECASE)

tracked = subprocess.check_output(["git", "-C", str(root), "ls-files"], text=True).splitlines()
hits = []
for rel in tracked:
    p = root / rel
    if not p.is_file() or p.suffix.lower() in binary_exts:
        continue
    txt = p.read_text("utf-8", errors="ignore")
    if p.suffix.lower() == ".svg":
        txt_no_font = re.sub(r"data:font/woff2;base64,[A-Za-z0-9+/=]+", "", txt)
        if ext_url_re.search(txt_no_font):
            hits.append(f"{rel}:external_svg_url")
        txt = txt_no_font
    for lineno, line in enumerate(txt.splitlines(), 1):
        if key_re.search(line):
            hits.append(f"{rel}:{lineno}:private_key_header")

if hits:
    for h in hits[:20]:
        print(f"FAIL: {h}", file=sys.stderr)
    sys.exit(1)
print("    static checks: OK")
PY

echo "==> security.sh: ALL CHECKS PASSED"

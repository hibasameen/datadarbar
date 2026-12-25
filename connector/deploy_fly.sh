#!/bin/bash
# Put the hosted connector on Fly.io, or update it after a data release.
#   connector/deploy_fly.sh --check    gather and check the files; send nothing
#   connector/deploy_fly.sh            the same, then deploy
# .github/workflows/connector.yml runs this on every data release; run it by hand only if that is not working.
# Needs flyctl, signed in (fly auth login), and the app created once (fly apps create pakistan-data-atlas).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"; repo="$(dirname "$here")"
stage="$(mktemp -d)"; trap 'rm -rf "$stage"' EXIT

# Only the files the image copies, in a folder of their own: nothing else in the repo is uploaded.
mkdir -p "$stage/connector" "$stage/app/assets/img" "$stage/app/data/warehouse"
cp "$here/fly.toml" "$here/Dockerfile" "$stage/"
cp "$here/"{requirements.txt,atlas_mcp.py,hosted.py} "$stage/connector/"
cp "$repo/app/assets/img/"{favicon.svg,apple-touch-icon.png,icon-128.png,favicon.ico} "$stage/app/assets/img/"
cp "$repo/app/data/warehouse/catalog.json" "$repo/app/data/warehouse/"*.parquet "$stage/app/data/warehouse/"
python3 - "$stage/app/data/warehouse" <<'PY'
import json, pathlib, sys
d = pathlib.Path(sys.argv[1]); cat = json.loads((d / "catalog.json").read_text())
bad = [t["file"] for t in cat["tables"] if not (d / t["file"]).is_file() or (d / t["file"]).read_bytes()[-4:] != b"PAR1"]
if bad:
    sys.exit("Missing or incomplete tables (still in iCloud?): " + ", ".join(bad))
print(f"Ready: {len(cat['tables'])} tables, data built {cat['generated']}, {sum(f.stat().st_size for f in d.iterdir()) / 1e6:.0f} MB")
PY
[ "${1:-}" = "--check" ] && exit 0
fly="$(command -v fly || command -v flyctl)" || { echo "flyctl is not installed: brew install flyctl"; exit 1; }
cd "$stage"
"$fly" deploy --remote-only --ha=false

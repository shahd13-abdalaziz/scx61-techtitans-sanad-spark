#!/usr/bin/env bash
# Gets the SANAD "Khaleej" subset (45,500 articles, 7 balanced categories, 66.8 MB zip)
# from Mendeley Data and extracts it to data/raw/Khaleej/<Category>/NNNN.txt
# (data/raw/ is git-ignored). Run from anywhere:  bash data/download.sh
#
# Resolution order:
#   1. data/raw/Khaleej/ already has .txt files -> nothing to do
#   2. data/raw/Khaleej.zip already exists (downloaded in a browser) -> just extract it
#   3. otherwise try to download it with curl (link from $KHALEEJ_URL, or looked up through
#      the Mendeley public API)
#
# TESTED 2026-12-12: the Mendeley API lookup works (it returns the file link), but the file
# download itself is blocked for curl by Cloudflare ("Just a moment..." page, HTTP 403).
# So step 3 will usually fail: download Khaleej.zip in a browser from
#   https://data.mendeley.com/datasets/57zpx667y9/2
# into data/raw/ and run this script again (steps 1-2 and the extraction work).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW_DIR="${SCRIPT_DIR}/raw"
TARGET="${RAW_DIR}/Khaleej"
ZIP="${RAW_DIR}/Khaleej.zip"
DATASET_ID="57zpx667y9"
VERSION="2"

manual_help() {
  echo "        Download Khaleej.zip (66.8 MB) in a browser from" >&2
  echo "        https://data.mendeley.com/datasets/${DATASET_ID}/${VERSION}" >&2
  echo "        put it in ${RAW_DIR}/ and run this script again." >&2
}

is_zip() {  # a real zip starts with the two bytes "PK"
  [ -f "$1" ] && [ "$(head -c 2 "$1")" = "PK" ]
}

report() {  # articles per category + total size
  echo "[done] articles per category:"
  for d in "${TARGET}"/*/; do
    echo "  $(basename "${d}"): $(find "${d}" -type f | wc -l)"
  done
  du -sh "${TARGET}"
}

mkdir -p "${RAW_DIR}"

# 1) Already extracted?
if [ -d "${TARGET}" ] && [ -n "$(find "${TARGET}" -type f -name '*.txt' -print -quit)" ]; then
  echo "[skip] ${TARGET} already has articles"
  report
  exit 0
fi

# 2/3) Get the zip
if [ ! -f "${ZIP}" ]; then
  URL="${KHALEEJ_URL:-}"
  if [ -z "${URL}" ]; then
    API="https://data.mendeley.com/public-api/datasets/${DATASET_ID}/files?folder_id=root&version=${VERSION}"
    echo "[download] looking up the Khaleej.zip link via the Mendeley API"
    URL="$(curl -fsSL "${API}" 2>/dev/null | python3 -c '
import json, sys
for f in json.load(sys.stdin):
    if f.get("filename") == "Khaleej.zip":
        print(f["content_details"]["download_url"])
        break
' 2>/dev/null || true)"
  fi
  if [ -z "${URL}" ]; then
    echo "[error] could not find the download link automatically." >&2
    manual_help
    exit 1
  fi
  echo "[download] fetching Khaleej.zip (may be blocked by Cloudflare)"
  if ! curl -L --fail --retry 2 --retry-delay 3 -A "Mozilla/5.0" -o "${ZIP}.part" "${URL}"; then
    echo "[error] the automatic download was refused (Mendeley/Cloudflare blocks curl)." >&2
    manual_help
    exit 1
  fi
  mv "${ZIP}.part" "${ZIP}"
fi

# Make sure what we have is really a zip (not an HTML error page saved under a .zip name)
if ! is_zip "${ZIP}"; then
  echo "[error] ${ZIP} is not a zip file (probably an HTML page or a broken download)." >&2
  echo "        Delete it, then:" >&2
  manual_help
  exit 1
fi

# 4) Extract (unzip if present, else Python's zipfile)
mkdir -p "${TARGET}"
echo "[extract] ${ZIP} -> ${TARGET}"
if command -v unzip >/dev/null 2>&1; then
  unzip -q -o "${ZIP}" -d "${TARGET}"
else
  python3 -m zipfile -e "${ZIP}" "${TARGET}"
fi

# 5) Report
report

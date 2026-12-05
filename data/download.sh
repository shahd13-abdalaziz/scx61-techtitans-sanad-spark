#!/usr/bin/env bash
# Gets the SANAD "Khaleej" subset (45,500 articles, 7 balanced categories, 66.8 MB zip)
# from Mendeley Data and extracts it to data/raw/Khaleej/<Category>/NNNN.txt
# (data/raw/ is git-ignored). Run from anywhere:  bash data/download.sh
#
# Resolution order:
#   1. data/raw/Khaleej/ already has .txt files -> nothing to do
#   2. data/raw/Khaleej.zip already exists (e.g. downloaded manually) -> just extract it
#   3. otherwise the zip is downloaded: from $KHALEEJ_URL if set, else the direct link is
#      looked up through the Mendeley public API.
#
# NOTE: step 3 (the automatic lookup) has NOT been tested against the live site. Steps 1-2
# and the extraction were tested. If step 3 fails, download Khaleej.zip by hand from
# https://data.mendeley.com/datasets/57zpx667y9/2 into data/raw/ and run this script again.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW_DIR="${SCRIPT_DIR}/raw"
TARGET="${RAW_DIR}/Khaleej"
ZIP="${RAW_DIR}/Khaleej.zip"
DATASET_ID="57zpx667y9"
VERSION="2"

mkdir -p "${RAW_DIR}"

# 1) Already extracted?
if [ -d "${TARGET}" ] && [ -n "$(find "${TARGET}" -type f -name '*.txt' -print -quit)" ]; then
  echo "[skip] ${TARGET} already has articles"
  exit 0
fi

# 2/3) Get the zip
if [ ! -f "${ZIP}" ]; then
  URL="${KHALEEJ_URL:-}"
  if [ -z "${URL}" ]; then
    API="https://data.mendeley.com/public-api/datasets/${DATASET_ID}/files?folder_id=root&version=${VERSION}"
    echo "[download] looking up the Khaleej.zip link via ${API}"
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
    echo "        Download Khaleej.zip manually from" >&2
    echo "        https://data.mendeley.com/datasets/${DATASET_ID}/${VERSION}" >&2
    echo "        into ${RAW_DIR}/ and run this script again." >&2
    exit 1
  fi
  echo "[download] fetching Khaleej.zip"
  curl -L --fail --retry 3 --retry-delay 5 -o "${ZIP}" "${URL}"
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
echo "[done] articles per category:"
for d in "${TARGET}"/*/; do
  echo "  $(basename "${d}"): $(find "${d}" -type f | wc -l)"
done
du -sh "${TARGET}"

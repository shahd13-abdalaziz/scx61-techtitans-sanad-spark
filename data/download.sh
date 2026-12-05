#!/usr/bin/env bash
# Downloads the SANAD dataset (Single-label Arabic News Articles Dataset) from Mendeley Data
# into data/raw/ (git-ignored). Run from anywhere:  bash data/download.sh
#
# NOTE: written without network access to Mendeley, so the download URL pattern and the
# archive layout have NOT been verified yet. If the download fails, open
# https://data.mendeley.com/datasets/57zpx667y9/2 in a browser, download the files manually
# into data/raw/ and re-run this script (it will extract whatever archives it finds).
#
# Override the URL with:  SANAD_URL=https://... bash data/download.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW_DIR="${SCRIPT_DIR}/raw"
URL="${SANAD_URL:-https://data.mendeley.com/public-api/zip/57zpx667y9/download/2}"
ZIP_PATH="${RAW_DIR}/sanad_download.zip"

mkdir -p "${RAW_DIR}"

# 1) Download (skipped if an archive is already there, e.g. downloaded manually)
if ls "${RAW_DIR}"/*.zip "${RAW_DIR}"/*.rar >/dev/null 2>&1; then
  echo "[download] archive(s) already in ${RAW_DIR}, skipping download"
else
  echo "[download] fetching ${URL}"
  curl -L --fail --retry 3 --retry-delay 5 -o "${ZIP_PATH}" "${URL}"
fi

# 2) Extract every archive found (Mendeley zips can contain nested .zip/.rar files)
extract() {
  local f="$1" out="${f%.*}"
  [ -d "${out}" ] && { echo "[extract] ${out} exists, skipping"; return; }
  mkdir -p "${out}"
  case "${f}" in
    *.zip) unzip -q -o "${f}" -d "${out}" ;;
    *.rar)
      if command -v unrar >/dev/null 2>&1; then unrar x -inul "${f}" "${out}/"
      elif command -v 7z >/dev/null 2>&1; then 7z x -y -o"${out}" "${f}" >/dev/null
      else echo "[extract] need unrar or 7z to open ${f}" >&2; rmdir "${out}"; return 1
      fi ;;
  esac
  echo "[extract] ${f} -> ${out}"
}

for pass in 1 2; do   # second pass handles archives found inside the first extraction
  while IFS= read -r -d '' f; do
    extract "${f}"
  done < <(find "${RAW_DIR}" \( -name '*.zip' -o -name '*.rar' \) -print0)
done

# 3) Quick report
echo "[done] top-level layout of ${RAW_DIR}:"
find "${RAW_DIR}" -maxdepth 3 -type d | sort | head -40
echo "[done] total size:"
du -sh "${RAW_DIR}"

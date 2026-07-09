#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${ROOT_DIR}/data/raw"
ZIP_PATH="${TARGET_DIR}/ml-25m.zip"
DATASET_DIR="${TARGET_DIR}/ml-25m"
URL="https://files.grouplens.org/datasets/movielens/ml-25m.zip"

mkdir -p "${TARGET_DIR}"

if [[ -d "${DATASET_DIR}" ]]; then
  echo "MovieLens already exists at ${DATASET_DIR}"
  exit 0
fi

if [[ ! -f "${ZIP_PATH}" ]]; then
  echo "Downloading MovieLens 25M..."
  curl -L --fail --retry 3 -o "${ZIP_PATH}" "${URL}"
fi

echo "Unpacking MovieLens 25M..."
unzip -q "${ZIP_PATH}" -d "${TARGET_DIR}"
echo "Ready: ${DATASET_DIR}"

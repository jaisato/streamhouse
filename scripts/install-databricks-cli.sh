#!/usr/bin/env bash
# Instala el binario fijado de Databricks CLI leyendo versión y SHA-256 desde databricks/cli.env.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
DEST="${1:-${REPO_ROOT}/.tools/bin}"

# shellcheck source=../databricks/cli.env
. "${REPO_ROOT}/databricks/cli.env"

if [[ -z "${DATABRICKS_CLI_VERSION:-}" || -z "${DATABRICKS_CLI_SHA256:-}" ]]; then
  echo "databricks/cli.env debe definir DATABRICKS_CLI_VERSION y DATABRICKS_CLI_SHA256" >&2
  exit 2
fi

BIN="${DEST}/databricks"
if [[ -x "${BIN}" ]] && "${BIN}" --version 2>/dev/null | grep -Fq "v${DATABRICKS_CLI_VERSION}"; then
  echo "${BIN}"
  exit 0
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

ARCHIVE="databricks_cli_${DATABRICKS_CLI_VERSION}_linux_amd64.zip"
URL="https://github.com/databricks/cli/releases/download/v${DATABRICKS_CLI_VERSION}/${ARCHIVE}"
ZIP_PATH="${TMP_DIR}/${ARCHIVE}"

curl -fsSL --proto '=https' --tlsv1.2 -o "${ZIP_PATH}" "${URL}"
printf '%s  %s\n' "${DATABRICKS_CLI_SHA256}" "${ZIP_PATH}" | sha256sum -c - >/dev/null

mkdir -p "${DEST}"
unzip -q -o "${ZIP_PATH}" databricks -d "${DEST}"
chmod 0755 "${BIN}"

INSTALLED="$("${BIN}" --version)"
if [[ "${INSTALLED}" != *"v${DATABRICKS_CLI_VERSION}"* ]]; then
  echo "Versión inesperada del CLI de Databricks: ${INSTALLED} (esperada v${DATABRICKS_CLI_VERSION})" >&2
  exit 1
fi

echo "${BIN}"

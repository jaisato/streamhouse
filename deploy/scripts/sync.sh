#!/usr/bin/env bash
# Empaqueta los ficheros operativos de una etiqueta git más sus digests y los envía al guardián SSH.
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "Uso: sync.sh <host> <vX.Y.Z> <images.env>" >&2
  exit 2
fi

host="$1"
tag="$2"
images_file="$3"

if [[ ! "$host" =~ ^[A-Za-z0-9][A-Za-z0-9._:-]*$ ]]; then
  echo "Servidor no válido: ${host}" >&2
  exit 2
fi

if [[ ! "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  echo "Etiqueta no válida (esperado vX.Y.Z): ${tag}" >&2
  exit 2
fi

if [[ ! -f "$images_file" ]]; then
  echo "No existe el fichero de digests: ${images_file} (descárgalo del Release con gh release download ${tag} -p images.env)" >&2
  exit 2
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

tmp_tar="$(mktemp)"
trap 'rm -f "$tmp_tar"' EXIT

python3 "${REPO_ROOT}/scripts/release.py" package \
  --ref "$tag" \
  --tag "$tag" \
  --images "$images_file" \
  --out "$tmp_tar" \
  --root "$REPO_ROOT"

ssh_opts=()
if [[ -n "${SSH_OPTS:-}" ]]; then
  read -r -a ssh_opts <<< "$SSH_OPTS"
fi

ssh "${ssh_opts[@]}" "deploy@${host}" "/usr/local/lib/streamhouse/ssh-gate sync ${tag}" < "$tmp_tar"

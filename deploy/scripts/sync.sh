#!/usr/bin/env bash
# Empaqueta los ficheros operativos de una etiqueta git y los envía al guardián SSH del servidor.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Uso: sync.sh <host> <vX.Y.Z>" >&2
  exit 2
fi

host="$1"
tag="$2"

if [[ ! "$host" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Servidor no válido: ${host}" >&2
  exit 2
fi

if [[ ! "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "Etiqueta no válida (esperado vX.Y.Z): ${tag}" >&2
  exit 2
fi

ssh_opts=()
if [[ -n "${SSH_OPTS:-}" ]]; then
  read -r -a ssh_opts <<< "$SSH_OPTS"
fi

git archive --format=tar "$tag" \
  compose.yaml \
  compose.prod.yaml \
  deploy \
  scripts/wait-for-stack.sh \
  | ssh "${ssh_opts[@]}" "deploy@${host}" "/usr/local/lib/streamhouse/ssh-gate sync ${tag}"

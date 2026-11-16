#!/usr/bin/env bash
# Empuja tres imágenes locales a un registro local, extrae sus digests de RepoDigests
# y genera `images-<tag>.env` y `<tag>.tar` para `make e2e` y los ensayos locales.
set -euo pipefail

if [[ $# -ne 6 ]]; then
  echo "Uso: scripts/local-release.sh <vX.Y.Z> <app_img> <spark_img> <airflow_img> <registro> <dir_salida>" >&2
  exit 2
fi

tag="$1"
app_src="$2"
spark_src="$3"
airflow_src="$4"
registry="${5%/}"
out_dir="$6"

if [[ ! "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  echo "Etiqueta no válida (esperado vX.Y.Z): '${tag}'" >&2
  exit 2
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$out_dir"

push_and_digest() {
  local kind="$1"
  local src_ref="$2"
  local repo="${registry}/streamhouse-${kind}"
  local target_ref="${repo}:${tag}"

  docker tag "$src_ref" "$target_ref" >/dev/null
  docker push "$target_ref" >/dev/null

  local repo_digests_json
  repo_digests_json="$(docker image inspect --format '{{json .RepoDigests}}' "$target_ref")"
  python3 - "$repo" "$repo_digests_json" <<'PY'
import json, sys

repo_prefix = sys.argv[1] + "@"
items = json.loads(sys.argv[2])
if not isinstance(items, list):
    raise SystemExit(1)
for entry in items:
    if isinstance(entry, str) and entry.startswith(repo_prefix):
        sys.stdout.write(entry.split("@", 1)[1])
        raise SystemExit(0)
if items and isinstance(items[0], str) and "@" in items[0]:
    sys.stdout.write(items[0].split("@", 1)[1])
    raise SystemExit(0)
raise SystemExit(1)
PY
}

app_digest="$(push_and_digest app "$app_src")"
spark_digest="$(push_and_digest spark "$spark_src")"
airflow_digest="$(push_and_digest airflow "$airflow_src")"

images_file="${out_dir}/images-${tag}.env"
tar_file="${out_dir}/${tag}.tar"

python3 "${REPO_ROOT}/scripts/release.py" images-env \
  --tag "$tag" \
  --app "$app_digest" \
  --spark "$spark_digest" \
  --airflow "$airflow_digest" \
  --out "$images_file"

python3 "${REPO_ROOT}/scripts/release.py" package \
  --ref HEAD \
  --tag "$tag" \
  --images "$images_file" \
  --out "$tar_file" \
  --root "$REPO_ROOT"

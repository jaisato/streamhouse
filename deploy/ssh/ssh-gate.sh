#!/usr/bin/env bash
# Guardián de órdenes SSH para el despliegue automatizado y manual en /opt/streamhouse.
# Vive en /usr/local/lib/streamhouse/ssh-gate (propiedad de root, escrito por cloud-init), fuera
# del árbol sincronizado. Con una clave restringida por `command=`, sshd pasa la orden en
# SSH_ORIGINAL_COMMAND; con la clave del administrador invocando el guion por su ruta, la orden
# llega en los argumentos posicionales.
set -euo pipefail

DEPLOY_ROOT="${STREAMHOUSE_DEPLOY_ROOT:-/opt/streamhouse}"
GATE_PATH="/usr/local/lib/streamhouse/ssh-gate"

reject() {
  local reason="$1"
  logger -t streamhouse-gate -- "orden rechazada: ${reason}" || true
  echo "Orden rechazada (${reason})" >&2
  exit 2
}

if [[ "${SSH_ORIGINAL_COMMAND+x}" == "x" ]]; then
  raw_cmd="$SSH_ORIGINAL_COMMAND"
else
  raw_cmd="$*"
fi

if [[ "$raw_cmd" == "$GATE_PATH" ]]; then
  raw_cmd=""
elif [[ "$raw_cmd" == "${GATE_PATH} "* ]]; then
  raw_cmd="${raw_cmd#"${GATE_PATH} "}"
fi

if [[ -z "$raw_cmd" ]]; then
  reject "orden vacía"
fi

if [[ "$raw_cmd" == *$'\n'* || "$raw_cmd" == *$'\r'* || ! "$raw_cmd" =~ ^[A-Za-z0-9._\ -]+$ ]]; then
  reject "caracteres no permitidos"
fi

sync_release() {
  local tag="$1"
  local releases_dir="${DEPLOY_ROOT}/releases"
  local target_dir="${releases_dir}/${tag}"
  local current_link="${DEPLOY_ROOT}/current"
  local stage_root=""

  mkdir -p "$releases_dir"
  stage_root="$(mktemp -d "${releases_dir}/.sync-${tag}.XXXXXX")"
  trap '[[ -n "${stage_root:-}" && -d "$stage_root" ]] && rm -rf -- "$stage_root"' EXIT

  local archive_file="${stage_root}/release.tar"
  local tree_dir="${stage_root}/tree"
  cat > "$archive_file"

  if ! python3 - "$archive_file" "$tree_dir" <<'PY'
import os
import sys
import tarfile

archive_path, out_dir = sys.argv[1], sys.argv[2]

ALLOWED_FILES = {"compose.yaml", "compose.prod.yaml", "scripts/wait-for-stack.sh"}
ALLOWED_DIRS = {"deploy", "scripts"}


def is_valid_path(name: str, is_dir: bool) -> bool:
    if not name or name.startswith("/") or "\\" in name or "\x00" in name:
        return False
    clean = name.rstrip("/") if is_dir else name
    if not clean or clean.endswith("/"):
        return False
    parts = clean.split("/")
    if any(part in ("", ".", "..") for part in parts):
        return False
    if is_dir:
        return clean in ALLOWED_DIRS or clean.startswith("deploy/")
    return clean in ALLOWED_FILES or clean.startswith("deploy/")


try:
    os.umask(0o022)
    with tarfile.open(archive_path, mode="r:*") as tf:
        members = tf.getmembers()
        if not members:
            sys.exit(1)
        os.makedirs(out_dir, mode=0o755, exist_ok=True)
        seen_files = 0
        for member in members:
            if member.isdir():
                if not is_valid_path(member.name, is_dir=True):
                    sys.exit(1)
                dest = os.path.join(out_dir, member.name.rstrip("/"))
                os.makedirs(dest, mode=0o755, exist_ok=True)
            elif member.isfile():
                if not is_valid_path(member.name, is_dir=False):
                    sys.exit(1)
                clean = member.name
                dest = os.path.join(out_dir, clean)
                os.makedirs(os.path.dirname(dest), mode=0o755, exist_ok=True)
                extracted = tf.extractfile(member)
                if extracted is None:
                    sys.exit(1)
                with extracted, open(dest, "wb") as fh:
                    while True:
                        chunk = extracted.read(65536)
                        if not chunk:
                            break
                        fh.write(chunk)
                os.chmod(dest, 0o755 if (member.mode & 0o111) else 0o644)
                seen_files += 1
            else:
                sys.exit(1)
        if seen_files == 0:
            sys.exit(1)
    images_env_path = os.path.join(out_dir, "deploy", "images.env")
    if not os.path.isfile(images_env_path) or os.path.islink(images_env_path):
        sys.exit(1)
    os.chmod(out_dir, 0o755)
    for root, dirs, _ in os.walk(out_dir):
        for dirname in dirs:
            os.chmod(os.path.join(root, dirname), 0o755)
except (OSError, tarfile.TarError):
    sys.exit(1)
PY
  then
    rm -rf -- "$stage_root"
    trap - EXIT
    reject "archivo tar no permitido"
  fi

  if [[ -e "$target_dir" ]]; then
    if diff -qr "$tree_dir" "$target_dir" >/dev/null 2>&1; then
      echo "La versión ${tag} ya estaba sincronizada sin cambios"
      exit 0
    fi
    if [[ -L "$current_link" || -e "$current_link" ]]; then
      local current_real target_real
      current_real="$(realpath "$current_link" 2>/dev/null || true)"
      target_real="$(realpath "$target_dir" 2>/dev/null || true)"
      if [[ -n "$current_real" && "$current_real" == "$target_real" ]]; then
        rm -rf -- "$stage_root"
        trap - EXIT
        reject "versión activa en uso"
      fi
    fi
    local old_dir="${stage_root}/old"
    mv "$target_dir" "$old_dir"
    mv "$tree_dir" "$target_dir"
    echo "Versión ${tag} actualizada"
    exit 0
  fi

  mv "$tree_dir" "$target_dir"
  echo "Versión ${tag} sincronizada"
}

if [[ "$raw_cmd" =~ ^sync\ (v[0-9]+\.[0-9]+\.[0-9]+)$ ]]; then
  sync_release "${BASH_REMATCH[1]}"
  exit 0
fi

if [[ "$raw_cmd" =~ ^deploy\ (v[0-9]+\.[0-9]+\.[0-9]+)$ ]]; then
  tag="${BASH_REMATCH[1]}"
  script="${DEPLOY_ROOT}/releases/${tag}/deploy/scripts/deploy.sh"
  if [[ ! -x "$script" ]]; then
    echo "No existe una versión ejecutable en releases/${tag}" >&2
    exit 4
  fi
  exec "$script" "$tag"
fi

if [[ "$raw_cmd" == "rollback" ]]; then
  script="${DEPLOY_ROOT}/current/deploy/scripts/deploy.sh"
  if [[ ! -x "$script" ]]; then
    echo "No hay versión activa desde la que volver atrás" >&2
    exit 4
  fi
  exec "$script" rollback
fi

if [[ "$raw_cmd" == "status" ]]; then
  script="${DEPLOY_ROOT}/current/deploy/scripts/status.sh"
  if [[ ! -x "$script" ]]; then
    echo "No hay versión activa que consultar" >&2
    exit 4
  fi
  exec "$script"
fi

reject "orden desconocida"

#!/usr/bin/env bash
# Envoltorio SSH exclusivo del job `deploy` de GitHub Actions.
# Valida parámetros antes de invocar ssh, fija opciones estrictas contra la huella verificada,
# nunca imprime la clave privada y traduce los códigos de salida de `ssh-gate` y `deploy.sh`.
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Uso:
  deploy/scripts/remote.sh sync <vX.Y.Z> <paquete.tar>
  deploy/scripts/remote.sh deploy <vX.Y.Z>
  deploy/scripts/remote.sh status
EOF
  exit 2
}

readonly RELEASE_TAG_RE='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
readonly HOST_RE='^[A-Za-z0-9][A-Za-z0-9._:-]*$'
readonly USER_RE='^[a-z_][a-z0-9_-]*$'

DEPLOY_USER="${DEPLOY_USER:-deploy}"
if [[ ! "$DEPLOY_USER" =~ $USER_RE ]]; then
  echo "Usuario remoto no válido: '${DEPLOY_USER}'" >&2
  exit 2
fi

if [[ -z "${DEPLOY_HOST:-}" || ! "${DEPLOY_HOST}" =~ $HOST_RE ]]; then
  echo "DEPLOY_HOST ausente o no válido" >&2
  exit 2
fi

if [[ -z "${DEPLOY_SSH_KEY_FILE:-}" || ! -f "${DEPLOY_SSH_KEY_FILE}" ]]; then
  echo "DEPLOY_SSH_KEY_FILE ausente o no existe en disco" >&2
  exit 2
fi

if [[ -z "${DEPLOY_KNOWN_HOSTS_FILE:-}" || ! -f "${DEPLOY_KNOWN_HOSTS_FILE}" ]]; then
  echo "DEPLOY_KNOWN_HOSTS_FILE ausente o no existe en disco" >&2
  exit 2
fi

[[ $# -ge 1 ]] || usage
action="$1"
shift

remote_cmd=""
package_file=""

case "$action" in
  sync)
    [[ $# -eq 2 ]] || usage
    tag="$1"
    package_file="$2"
    if [[ ! "$tag" =~ $RELEASE_TAG_RE ]]; then
      echo "Etiqueta de versión no válida: '${tag}'" >&2
      exit 2
    fi
    if [[ ! -f "$package_file" ]]; then
      echo "No existe el paquete de despliegue: '${package_file}'" >&2
      exit 2
    fi
    remote_cmd="sync ${tag}"
    ;;
  deploy)
    [[ $# -eq 1 ]] || usage
    tag="$1"
    if [[ ! "$tag" =~ $RELEASE_TAG_RE ]]; then
      echo "Etiqueta de versión no válida: '${tag}'" >&2
      exit 2
    fi
    remote_cmd="deploy ${tag}"
    ;;
  status)
    [[ $# -eq 0 ]] || usage
    remote_cmd="status"
    ;;
  *)
    usage
    ;;
esac

ssh_args=(
  -i "$DEPLOY_SSH_KEY_FILE"
  -o IdentitiesOnly=yes
  -o BatchMode=yes
  -o StrictHostKeyChecking=yes
  -o "UserKnownHostsFile=${DEPLOY_KNOWN_HOSTS_FILE}"
  -o ConnectTimeout=20
  -o ServerAliveInterval=30
  -o ServerAliveCountMax=6
  "${DEPLOY_USER}@${DEPLOY_HOST}"
  "$remote_cmd"
)

rc=0
if [[ "$action" == "sync" ]]; then
  ssh "${ssh_args[@]}" < "$package_file" || rc=$?
else
  ssh "${ssh_args[@]}" </dev/null || rc=$?
fi

if ((rc == 0)); then
  exit 0
fi

explain_code() {
  case "$1" in
    1) printf 'El despliegue no terminó bien (salida 1): lo habitual es que la versión nueva fallara y el servidor volviera solo a la anterior; confírmalo con `status` y con el último registro de /opt/streamhouse/logs/.' ;;
    2) printf 'El guardián SSH rechazó la orden o el contenido del paquete (salida 2).' ;;
    3) printf 'Fallo crítico: falló la nueva versión y también falló la vuelta atrás automática (salida 3).' ;;
    4) printf 'No se desplegó (salida 4): falta la versión pedida o sus digests no son válidos, no hay versión anterior o verificada a la que volver, el directorio de estado no sirve, no se pudieron descargar sus imágenes o falló el primer despliegue; la salida 4 nunca toca la última versión verificada.' ;;
    5) printf 'Espacio libre en disco insuficiente en el servidor (> 85 %% ocupado, salida 5).' ;;
    6) printf 'Otra operación sostiene el cerrojo del servidor (copia nocturna, restauración o despliegue en curso, salida 6).' ;;
    255) printf 'Fallo de transporte o autenticación SSH (host, huella known_hosts o clave rechazada, salida 255).' ;;
    *) printf 'La orden remota terminó con salida inesperada (%d).' "$1" ;;
  esac
}

msg="$(explain_code "$rc")"
if [[ "${GITHUB_ACTIONS:-false}" == "true" ]]; then
  echo "::error::${msg}" >&2
else
  echo "${msg}" >&2
fi
exit "$rc"

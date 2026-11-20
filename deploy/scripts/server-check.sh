#!/usr/bin/env bash
# Verifica por SSH el endurecimiento del servidor aprovisionado por cloud-init.
# Imprime una línea OK/FALLA por comprobación y sale con 1 si falla alguna.
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Uso: server-check.sh <host>" >&2
  exit 2
fi

host="$1"
if [[ ! "$host" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Servidor no válido: ${host}" >&2
  exit 2
fi

failures=0
ssh_opts=()
if [[ -n "${SSH_OPTS:-}" ]]; then
  read -r -a ssh_opts <<< "$SSH_OPTS"
fi

remote_out=""
deploy_rc=0
remote_out="$(ssh "${ssh_opts[@]}" -o BatchMode=yes -o ConnectTimeout=10 "deploy@${host}" 'bash -s' <<'EOF'
set -u
rc=0
check() {
  local label="$1"
  shift
  if "$@"; then
    echo "OK ${label}"
  else
    echo "FALLA ${label}"
    rc=1
  fi
}

ver="$(docker version --format '{{.Server.Version}}' 2>/dev/null || true)"
[[ "$ver" == "29.9.3" ]] && echo "OK docker ${ver}" || { echo "FALLA docker (${ver:-ausente})"; rc=1; }

swap_bytes="$(awk 'NR > 1 {sum += $3} END {print sum + 0}' /proc/swaps 2>/dev/null || echo 0)"
((swap_bytes >= 1900000)) && echo "OK swap 2.0G" || { echo "FALLA swap (${swap_bytes} KiB)"; rc=1; }

if sudo -n true >/dev/null 2>&1; then
  echo "FALLA sudo sin contraseña permitido"
  rc=1
else
  echo "OK sudo denegado"
fi

check "PasswordAuthentication no" grep -q '^PasswordAuthentication no' /etc/ssh/sshd_config.d/50-streamhouse.conf
check "fail2ban active" systemctl is-active --quiet fail2ban
check "timer enabled" systemctl is-enabled --quiet streamhouse-backup.timer

tz="$(cat /etc/timezone 2>/dev/null || timedatectl show -p Timezone --value 2>/dev/null || true)"
[[ "$tz" == "Etc/UTC" || "$tz" == "UTC" ]] && echo "OK timezone ${tz}" || { echo "FALLA timezone (${tz})"; rc=1; }

dir_meta="$(stat -c '%U:%G %a' /opt/streamhouse 2>/dev/null || true)"
[[ "$dir_meta" == "deploy:deploy 750" ]] && echo "OK /opt/streamhouse ${dir_meta}" || { echo "FALLA /opt/streamhouse (${dir_meta})"; rc=1; }

exit "$rc"
EOF
)" || deploy_rc=$?

# ssh sale con 255 cuando no abre la sesión o se le corta a medias (las comprobaciones remotas solo
# salen con 0 o 1). Sin sesión completa como deploy, que root no entre no prueba nada: con BatchMode,
# una clave con frase que no está en el agente tampoco entra. Lo que llegara antes del corte se enseña.
if ((deploy_rc == 255)); then
  if [[ -n "$remote_out" ]]; then
    printf '%s\n' "$remote_out"
  fi
  echo "FALLA ssh deploy@${host}: no se pudo entrar o la sesión se cortó (¿clave sin cargar? ssh-add <clave>)"
  exit 1
fi

if ssh "${ssh_opts[@]}" -o BatchMode=yes -o ConnectTimeout=10 "root@${host}" true >/dev/null 2>&1; then
  echo "FALLA ssh root@${host} aceptado"
  failures=1
else
  echo "OK ssh root@${host} denegado"
fi

if ((deploy_rc != 0)); then
  failures=1
fi

printf '%s\n' "$remote_out"
if printf '%s\n' "$remote_out" | grep -q '^FALLA '; then
  failures=1
fi

exit "$failures"

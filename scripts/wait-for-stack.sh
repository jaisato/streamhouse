#!/usr/bin/env bash
# Espera a que el stack de compose esté listo: los servicios de larga duración en `healthy`
# (o `running` si no tienen healthcheck) y los de inicialización terminados con código 0.
# `docker compose up --wait` no sirve porque da por fallido cualquier contenedor que termina.
set -euo pipefail

timeout_s="${WAIT_TIMEOUT:-180}"
deadline=$((SECONDS + timeout_s))

while :; do
  pending=()
  failed=()
  while read -r service state health exit_code; do
    [[ -z "$service" ]] && continue
    case "$state" in
      running)
        [[ "$health" == "healthy" || "$health" == "-" ]] || pending+=("$service($health)")
        ;;
      exited)
        [[ "$exit_code" == "0" ]] || failed+=("$service(exit $exit_code)")
        ;;
      *)
        pending+=("$service($state)")
        ;;
    esac
  done < <(docker compose ps -a --format '{{.Service}} {{.State}} {{if .Health}}{{.Health}}{{else}}-{{end}} {{.ExitCode}}')

  if ((${#failed[@]})); then
    echo "Servicios con error: ${failed[*]}" >&2
    for item in "${failed[@]}"; do docker compose logs --tail 20 "${item%%(*}" >&2; done
    exit 1
  fi
  if ((${#pending[@]} == 0)); then
    echo "Stack listo"
    exit 0
  fi
  if ((SECONDS >= deadline)); then
    echo "Tiempo agotado (${timeout_s}s) esperando a: ${pending[*]}" >&2
    exit 1
  fi
  sleep 2
done

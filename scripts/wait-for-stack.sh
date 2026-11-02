#!/usr/bin/env bash
# Espera a que el stack de compose esté listo: los servicios de larga duración en `healthy`
# (o `running` si no tienen healthcheck) y los de inicialización terminados con código 0.
# `docker compose up --wait` no sirve porque da por fallido cualquier contenedor que termina.
#
# Un contenedor sin healthcheck y con política de reinicio `no` es un trabajo de inicialización:
# mientras siga en `running` el stack no está listo. Sin esta distinción `make up` volvería con
# `objectstore-init` todavía creando buckets o calentando el almacén, y lo que viniera después
# (`make smoke`, un job) se toparía con un almacén a medio preparar. Por eso cada servicio de
# compose.yaml tiene que declarar `restart` (lo comprueba tests/unit/test_compose_files.py).
#
# Solo mira los servicios de los perfiles activos (COMPOSE_PROFILES): `ps -a` lista también los
# contenedores parados de los demás, como un `kafka-ui` que se mató en otra sesión, y no son un error.
set -euo pipefail

timeout_s="${WAIT_TIMEOUT:-180}"
deadline=$((SECONDS + timeout_s))

# La lista se pide aparte, y no con `mapfile < <(docker compose config --services)`, para que un fallo
# de compose (p. ej. un secreto sin definir) aborte aquí con su propio mensaje en lugar de dejarla vacía.
active="$(docker compose config --services)"
if [[ -z "$active" ]]; then
  echo "No hay servicios activos: revisa COMPOSE_PROFILES" >&2
  exit 1
fi
mapfile -t services <<< "$active"

is_one_shot() {
  [[ "$(docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' "$1")" == "no" ]]
}

while :; do
  pending=()
  failed=()
  while read -r service state health exit_code container; do
    [[ -z "$service" ]] && continue
    case "$state" in
      running)
        if [[ "$health" == "-" ]]; then
          if is_one_shot "$container"; then pending+=("$service(running)"); fi
        elif [[ "$health" != "healthy" ]]; then
          pending+=("$service($health)")
        fi
        ;;
      exited)
        [[ "$exit_code" == "0" ]] || failed+=("$service(exit $exit_code)")
        ;;
      *)
        pending+=("$service($state)")
        ;;
    esac
  done < <(docker compose ps -a --format '{{.Service}} {{.State}} {{if .Health}}{{.Health}}{{else}}-{{end}} {{.ExitCode}} {{.Name}}' "${services[@]}")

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

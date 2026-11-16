#!/bin/sh
# Extrae únicamente el origen HTTPS (`https://host[:puerto]`) de STREAMHOUSE_ALERTS_WEBHOOK_URL
# hacia STREAMHOUSE_ALERTS_WEBHOOK_UPSTREAM para el relé interno :8099 de Caddy, sin exponer nunca
# la ruta secreta en argumentos de proceso ni permitir orígenes arbitrarios.
set -eu

webhook_url="${STREAMHOUSE_ALERTS_WEBHOOK_URL:-}"
webhook_upstream=""

if [ -n "$webhook_url" ]; then
  case "$webhook_url" in
    https://*)
      rest="${webhook_url#https://}"
      rest_no_query="${rest%%\?*}"
      authority="${rest_no_query%%/*}"
      ;;
    *)
      echo "STREAMHOUSE_ALERTS_WEBHOOK_URL debe usar https://" >&2
      exit 2
      ;;
  esac

  case "$authority" in
    ""|*@*|*[!A-Za-z0-9.:-]*)
      echo "Autoridad no válida en STREAMHOUSE_ALERTS_WEBHOOK_URL" >&2
      exit 2
      ;;
  esac

  webhook_upstream="https://${authority}"
fi

export STREAMHOUSE_ALERTS_WEBHOOK_UPSTREAM="$webhook_upstream"
exec caddy "$@"

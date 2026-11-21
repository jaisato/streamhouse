# Interfaz única del proyecto. `make help` lista los objetivos.
.DEFAULT_GOAL := help
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
UV ?= uv
COMPOSE ?= docker compose

# Valores ficticios solo para validar la sintaxis de compose sin un .env real.
COMPOSE_DUMMY_ENV := POSTGRES_PASSWORD=x STREAMHOUSE_DB_PASSWORD=x AIRFLOW_DB_PASSWORD=x \
	STREAMHOUSE_S3_ACCESS_KEY=x STREAMHOUSE_S3_SECRET_KEY=x STREAMHOUSE_PRODUCER_PEPPER=x \
	STREAMHOUSE_STREAMING_CONTROL_TOKEN=x STREAMHOUSE_API_KEY_PEPPER=x AIRFLOW_FERNET_KEY=x \
	AIRFLOW_JWT_SECRET=x AIRFLOW_API_SECRET_KEY=x AIRFLOW_ADMIN_PASSWORD=x AIRFLOW_DEMO_PASSWORD=x

PROD_DUMMY_ENV := $(COMPOSE_DUMMY_ENV) \
	STREAMHOUSE_DOMAIN=streamhouse.example.test ACME_EMAIL=ops@streamhouse.example.test \
	STREAMHOUSE_IMAGE=ghcr.io/jaisato/streamhouse-app \
	STREAMHOUSE_SPARK_IMAGE=ghcr.io/jaisato/streamhouse-spark \
	STREAMHOUSE_AIRFLOW_IMAGE=ghcr.io/jaisato/streamhouse-airflow IMAGE_TAG=v0.0.0 \
	STREAMHOUSE_APP_DIGEST=sha256:1111111111111111111111111111111111111111111111111111111111111111 \
	STREAMHOUSE_SPARK_DIGEST=sha256:2222222222222222222222222222222222222222222222222222222222222222 \
	STREAMHOUSE_AIRFLOW_DIGEST=sha256:3333333333333333333333333333333333333333333333333333333333333333 \
	STREAMHOUSE_DB_APP_PASSWORD=x \
	STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY=x STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY=x \
	STREAMHOUSE_S3_API_ACCESS_KEY=x STREAMHOUSE_S3_API_SECRET_KEY=x \
	STREAMHOUSE_S3_SIGNER_ACCESS_KEY=x STREAMHOUSE_S3_SIGNER_SECRET_KEY=x \
	STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY=x STREAMHOUSE_S3_DASHBOARD_SECRET_KEY=x \
	STREAMHOUSE_S3_TASKS_ACCESS_KEY=x STREAMHOUSE_S3_TASKS_SECRET_KEY=x \
	STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN=x STREAMHOUSE_API_METRICS_TOKEN=x

# Imagen de hadolint fijada por digest; la usan este Makefile y el job «Repositorio» del CI.
HADOLINT_IMAGE := hadolint/hadolint:v2.15.1@sha256:32dac94127fd60b7b7e3fbfc65e1383b9b5e25c9bfd7b8536de7a539fe68a12d
# Imagen de Caddy fijada por digest para validar deploy/caddy/Caddyfile.
CADDY_IMAGE := caddy:2.11.9-alpine@sha256:0bbb055bda6793c999bde78b1b5ce3e89f829fb031af2cf50056ea1246559fee
# Imagen de Terraform fijada por digest para `make tf-*` y el job «Repositorio» del CI.
TERRAFORM_IMAGE := hashicorp/terraform:1.17.1@sha256:a5d5a5a892c98f60fcbfa81eac2a40fc19e7b3fa7719bccae10ff6111d22524a
# Imagen base de Ubuntu 24.04 fijada por digest para validar el esquema de cloud-init.
CLOUD_INIT_IMAGE := ubuntu:24.04@sha256:2198e4c65076e9cb0b3d695219df667c0e3b0072da64ca3c2648aca17dcecaf5
TF_RUN = docker run --rm -u "$$(id -u):$$(id -g)" -e HOME=/tmp -v "$(CURDIR):/work" -w /work $(TERRAFORM_IMAGE) -chdir=infra/terraform
TF_ARGS ?=
PROD_ENV ?= $(HOME)/.config/streamhouse/prod.env
DEPLOY_HOST ?=
GHCR_USER ?= jaisato
DEPLOY_TAG ?=
IMAGES ?=
DOMAIN ?=
EXPORT_KEY_ENV ?=
SSH_OPTS ?=
# Imagen de Trivy fijada por digest para `make image-scan`.
TRIVY_IMAGE := aquasec/trivy:0.76.2@sha256:8f6bb947dbc528902e11f2f5be52f7b519f6a39d5d148f41166f2040499768fb
# Registro OCI local fijado por digest para `make e2e` y los ensayos locales de despliegue.
REGISTRY_IMAGE := registry:3.1.2@sha256:82f6ff4a7f982960c8aa51617fea3aabc485df6e55cce80d22deb1de36f1bc3c
TRIVY_RUN = docker run --rm -v /var/run/docker.sock:/var/run/docker.sock:ro \
	-v streamhouse-trivy-cache:/root/.cache/ \
	-v "$(CURDIR)/.trivyignore.yaml:/work/.trivyignore.yaml:ro" -w /work \
	$(TRIVY_IMAGE) image --scanners vuln --ignore-unfixed --ignorefile .trivyignore.yaml

# Prefijo, etiqueta y metadatos OCI de `make docker-build*`, `make image-smoke` y `make image-scan`.
IMAGE_PREFIX ?= streamhouse
IMAGE ?=
TAG ?= local
VERSION ?= dev
REVISION ?= $(shell git rev-parse --short HEAD)
SCAN_IMAGES ?= app spark airflow
SCAN_THIRD_PARTY ?= yes

# Eventos por segundo de `make produce`.
RATE ?= 50
# Horas de Bronze que revisa `make backfill`.
HOURS ?= 24
# Fichero de entorno que lee compose en `make chaos` (el guion no lo lee).
ENV_FILE ?= .env
# Semilla y duración del guion de caos (`make chaos`, `make chaos-plan`).
SEED ?= 42
MINUTES ?= 6
STORE_MINUTES ?= 8
CHAOS_ARGS = --seed $(SEED) --minutes $(MINUTES) --env-file $(ENV_FILE)
# Tasas (ev/s) y minutos de prueba de resistencia de `make perf` (0: sin ella).
PERF_RATES ?= 500,1000,2000
SOAK ?= 0
PERF_ARGS = --rates=$(PERF_RATES) --minutes $(MINUTES) --soak $(SOAK) --env-file $(ENV_FILE)
# Parámetros del stack de producción aislado en local (`make e2e`, `make prod-soak`, `make history-measure`).
E2E_PROJECT ?= streamhouse-e2e
E2E_IMAGE_PREFIX ?= streamhouse-e2e
E2E_TAG ?= v0.0.2
E2E_DOMAIN ?= streamhouse.localhost
E2E_PORT ?= 18443
E2E_SUBNET ?= 10.231.19.0/24
E2E_SCRATCH ?= /tmp/streamhouse-e2e
E2E_REGISTRY_NAME ?= streamhouse-e2e-registry
E2E_REGISTRY_VOLUME ?= streamhouse-e2e-registry-data
E2E_REGISTRY_ADDR ?= 127.0.0.1:15000
KEEP ?= 0
SOAK_MINUTES ?= 60
SOAK_OUT ?= docs/perf/perf-prod-local.json
HISTORY_DAYS ?= 30
HISTORY_UNTIL ?= $(shell date -u +%Y-%m-%d)

.PHONY: help install lock lint format typecheck test test-dags test-integration e2e e2e-down prod-soak history-measure bench bench-save perf perf-day audit prod-config caddy-validate tf-init tf-fmt tf-validate tf-plan tf-apply tf-output tf-lock cloud-init-check docs-check repo-checks ci clean env env-prod deploy-bootstrap deploy-env deploy-sync deploy-run deploy-status deploy-check deploy-check-e2e server-check release-check release-notes release-prepare up down down-volumes ps logs streaming-logs airflow-logs smoke s3-compat schemas docker-build docker-build-spark docker-build-airflow image-smoke image-scan image-digests hadolint topics produce lakehouse-show lakehouse-fixtures dbt-test gold-build gx-validate art10-report optimize compact vacuum retention backfill streaming-health streaming-metrics chaos chaos-store chaos-plan api-serve api-migrate api-audit-verify api-keys export-run api-sweep openapi dashboard dab-cli dab-sample dab-expected dab-upload dab-validate dab-deploy dab-run dab-parity dab-destroy

help: ## Muestra esta ayuda
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

install: ## Instala dependencias exactas de uv.lock (todas las extras y los grupos dev y airflow), como el CI
	$(UV) sync --locked --all-extras --group airflow

lock: ## Regenera uv.lock
	$(UV) lock

lint: ## uv.lock al día, ruff check y ruff format --check
	$(UV) lock --check
	$(UV) run ruff check .
	$(UV) run ruff format --check .

format: ## Aplica los arreglos automáticos de ruff y el formateo
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

typecheck: ## mypy estricto sobre src/ y los guiones de scripts/ que lista pyproject.toml
	$(UV) run mypy

schemas: ## Regenera schemas/*.v1.json desde los modelos de eventos (tras cambiar un modelo o actualizar pydantic)
	$(UV) run streamhouse contracts export-schemas --out schemas

# Sin ajustes ni base: el documento sale de las rutas. Un test unitario lo compara con lo que sirve la app.
openapi: ## Regenera docs/openapi.json desde las rutas de la API (tras cambiar una ruta o sus errores)
	$(UV) run streamhouse api openapi --out docs/openapi.json

test: ## Tests unitarios con cobertura (mínimo 85 %)
	$(UV) run pytest --cov --cov-report=term-missing

# testpaths es tests/unit: la ruta explícita es necesaria. Con --group airflow uv instala Airflow (o falla)
# en lugar de dejar que tests/dags/conftest.py omita todos los tests.
test-dags: ## Tests de los DAG de Airflow: integridad, horarios, pools y tareas (con el grupo airflow)
	$(UV) run --group airflow pytest tests/dags

test-integration: ## Tests de integración con Kafka, SeaweedFS y Postgres reales en contenedores (requiere Docker)
	$(UV) run pytest -m integration tests/integration

e2e: ## Levanta el stack de producción aislado por el guardián SSH, ejecuta tests/e2e y lo borra (KEEP=1 lo conserva)
	@test -z "$$(git status --porcelain)" || { \
		echo "make e2e requiere el árbol limpio (empaqueta desde git archive HEAD)" >&2; exit 2; }
	$(MAKE) docker-build docker-build-spark docker-build-airflow \
		IMAGE_PREFIX="$(E2E_IMAGE_PREFIX)" TAG="$(E2E_TAG)" VERSION="$(patsubst v%,%,$(E2E_TAG))"
	$(MAKE) e2e-down E2E_SCRATCH="$(E2E_SCRATCH)" E2E_PROJECT="$(E2E_PROJECT)"
	@set -euo pipefail; \
	if [[ "$(KEEP)" != "1" ]]; then \
		trap '$(MAKE) e2e-down E2E_SCRATCH="$(E2E_SCRATCH)" E2E_PROJECT="$(E2E_PROJECT)"' EXIT; \
	fi; \
	mkdir -p "$(E2E_SCRATCH)/deploy-root" "$(E2E_SCRATCH)/packages"; \
	docker run -d --name "$(E2E_REGISTRY_NAME)" \
		-p "$(E2E_REGISTRY_ADDR):5000" \
		-v "$(E2E_REGISTRY_VOLUME):/var/lib/registry" \
		$(REGISTRY_IMAGE) >/dev/null; \
	for _ in $$(seq 1 30); do \
		if $(UV) run python -c "import urllib.request; urllib.request.urlopen('http://$(E2E_REGISTRY_ADDR)/v2/', timeout=2).read()" >/dev/null 2>&1; then \
			break; \
		fi; \
		sleep 0.5; \
	done; \
	./scripts/local-release.sh "$(E2E_TAG)" \
		"$(E2E_IMAGE_PREFIX)-app:$(E2E_TAG)" \
		"$(E2E_IMAGE_PREFIX)-spark:$(E2E_TAG)" \
		"$(E2E_IMAGE_PREFIX)-airflow:$(E2E_TAG)" \
		"$(E2E_REGISTRY_ADDR)" \
		"$(E2E_SCRATCH)/packages"; \
	( \
		umask 077; \
		./scripts/gen-env.sh --production \
			--out "$(E2E_SCRATCH)/deploy-root/.env" \
			--domain "$(E2E_DOMAIN)" \
			--acme-email "ops@$(E2E_DOMAIN)" \
			--tls-mode internal \
			--images "$(E2E_REGISTRY_ADDR)/streamhouse" \
			--force; \
		printf '\nSTREAMHOUSE_PROD_SUBNET=%s\n' "$(E2E_SUBNET)" >> "$(E2E_SCRATCH)/deploy-root/.env"; \
	); \
	STREAMHOUSE_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
		SSH_ORIGINAL_COMMAND="sync $(E2E_TAG)" \
		./deploy/ssh/ssh-gate.sh < "$(E2E_SCRATCH)/packages/$(E2E_TAG).tar"; \
	STREAMHOUSE_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
		COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
		STREAMHOUSE_COMPOSE_EXTRA="$(CURDIR)/compose.e2e.yaml" \
		STREAMHOUSE_PRUNE_DANGLING=false \
		SSH_ORIGINAL_COMMAND="deploy $(E2E_TAG)" \
		./deploy/ssh/ssh-gate.sh; \
	for _ in $$(seq 1 20); do \
		$(UV) run python -c "import socket, ssl; ctx = ssl._create_unverified_context(); s = socket.create_connection(('127.0.0.1', $(E2E_PORT)), timeout=2); w = ctx.wrap_socket(s, server_hostname='$(E2E_DOMAIN)'); w.close()" >/dev/null 2>&1 || true; \
		if STREAMHOUSE_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
			COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
			STREAMHOUSE_COMPOSE_EXTRA="$(CURDIR)/compose.e2e.yaml" \
			"$(E2E_SCRATCH)/deploy-root/current/deploy/scripts/compose.sh" \
			exec -T caddy cat /data/caddy/pki/authorities/local/root.crt > "$(E2E_SCRATCH)/caddy-root.crt" 2>/dev/null \
			&& [[ -s "$(E2E_SCRATCH)/caddy-root.crt" ]]; then \
			break; \
		fi; \
		sleep 1; \
	done; \
	chmod 644 "$(E2E_SCRATCH)/caddy-root.crt"; \
	test -s "$(E2E_SCRATCH)/caddy-root.crt" || { echo "No se pudo exportar la CA interna de Caddy" >&2; exit 1; }; \
	E2E_SCRATCH="$(E2E_SCRATCH)" \
	E2E_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
	E2E_ENV_FILE="$(E2E_SCRATCH)/deploy-root/.env" \
	E2E_CA_CERT="$(E2E_SCRATCH)/caddy-root.crt" \
	E2E_DOMAIN="$(E2E_DOMAIN)" \
	E2E_PORT="$(E2E_PORT)" \
	COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
	E2E_COMPOSE_EXTRA="$(CURDIR)/compose.e2e.yaml" \
	$(UV) run pytest -m e2e tests/e2e

e2e-down: ## Para y borra los contenedores, redes, volúmenes y el directorio temporal del stack e2e
	@if [[ -x "$(E2E_SCRATCH)/deploy-root/current/deploy/scripts/compose.sh" ]]; then \
		STREAMHOUSE_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
		COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
		STREAMHOUSE_COMPOSE_EXTRA="$(CURDIR)/compose.e2e.yaml" \
		"$(E2E_SCRATCH)/deploy-root/current/deploy/scripts/compose.sh" \
		--profile '*' down --volumes --remove-orphans >/dev/null 2>&1 || true; \
	fi
	@$(PROD_DUMMY_ENV) COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
		$(COMPOSE) -f compose.yaml -f compose.prod.yaml -f compose.e2e.yaml \
		--profile '*' down --volumes --remove-orphans >/dev/null 2>&1 || true
	@docker rm -f "$(E2E_REGISTRY_NAME)" >/dev/null 2>&1 || true
	@docker volume rm "$(E2E_REGISTRY_VOLUME)" >/dev/null 2>&1 || true
	@rm -rf "$(E2E_SCRATCH)"

prod-soak: ## Muestrea durante SOAK_MINUTES (60) la memoria y los cgroups de E2E_PROJECT a 50 ev/s
	$(UV) run python scripts/prod_soak.py --project "$(E2E_PROJECT)" --minutes "$(SOAK_MINUTES)" --out "$(SOAK_OUT)"

history-measure: ## Siembra HISTORY_DAYS días antes de HISTORY_UNTIL en E2E_PROJECT (con producer y streaming parados) y mide gold build
	@test -f "$(E2E_SCRATCH)/deploy-root/.env" || { echo "Levanta antes el stack con make e2e KEEP=1" >&2; exit 2; }
	@set -euo pipefail; \
	compose_sh="$(E2E_SCRATCH)/deploy-root/current/deploy/scripts/compose.sh"; \
	STREAMHOUSE_DEPLOY_ROOT="$(E2E_SCRATCH)/deploy-root" \
		COMPOSE_PROJECT_NAME="$(E2E_PROJECT)" \
		STREAMHOUSE_COMPOSE_EXTRA="$(CURDIR)/compose.e2e.yaml" \
		"$$compose_sh" stop producer streaming; \
	umask 077; \
	seed_env="$$(mktemp "$(E2E_SCRATCH)/.seed-env.XXXXXX")"; \
	trap 'rm -f "$$seed_env"' EXIT; \
	awk -F= '\
		$$1 == "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY" { print "STREAMHOUSE_S3_ACCESS_KEY=" substr($$0, index($$0, "=")+1) } \
		$$1 == "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY" { print "STREAMHOUSE_S3_SECRET_KEY=" substr($$0, index($$0, "=")+1) } \
		$$1 == "STREAMHOUSE_PRODUCER_PEPPER" { print $$0 } \
	' "$(E2E_SCRATCH)/deploy-root/.env" > "$$seed_env"; \
	printf 'STREAMHOUSE_S3_ENDPOINT=http://objectstore:8333\nSTREAMHOUSE_ORCHESTRATION_CONTROL_URL=http://streaming:8090\n' >> "$$seed_env"; \
	docker run --rm --network "$(E2E_PROJECT)" --env-file "$$seed_env" \
		-v "$(CURDIR)/scripts/history_seed.py:/tmp/history_seed.py:ro" \
		--entrypoint bash "$(E2E_IMAGE_PREFIX)-spark:$(E2E_TAG)" -eu -c \
		'py4j=(/opt/spark/python/lib/py4j-*-src.zip); export PYTHONPATH="/opt/spark/python/lib/pyspark.zip:$${py4j[0]}"; exec /app/.venv/bin/python /tmp/history_seed.py --days "$(HISTORY_DAYS)" --until "$(HISTORY_UNTIL)" --seed "$(SEED)"'; \
	docker run --rm --network "$(E2E_PROJECT)" \
		--user 10001:10001 \
		--cap-drop ALL --security-opt no-new-privileges:true \
		--memory 1536m --memory-swap 1536m --pids-limit 512 \
		-e HOME=/tmp \
		--env-file "$$seed_env" \
		"$(E2E_IMAGE_PREFIX)-app:$(E2E_TAG)" gold build --target prod

bench: ## Micro-benchmarks (pytest-benchmark): decodificador, typed_payload, escritura de Silver, hash de la auditoría y página de un titular en 1 M de filas
	$(UV) run pytest tests/perf --benchmark-only

# El CI compara su resultado con esta referencia (scripts/bench_compare.py); se regenera en el runner.
bench-save: ## Micro-benchmarks guardando la referencia en tests/perf/baseline.json (ver CONTRIBUTING)
	$(UV) run pytest tests/perf --benchmark-only --benchmark-json=tests/perf/baseline.json

audit: ## Auditoría de vulnerabilidades de las dependencias fijadas (pip-audit)
	$(UV) export --frozen --all-extras --all-groups --no-emit-project --format requirements-txt \
		| $(UV) run pip-audit --requirement /dev/stdin --disable-pip --progress-spinner off

prod-config: ## Valida la superposición de producción (compose.yaml + compose.prod.yaml) con valores ficticios
	$(PROD_DUMMY_ENV) $(COMPOSE) -f compose.yaml -f compose.prod.yaml \
		--profile core --profile streaming --profile orchestration --profile serving config -q

caddy-validate: ## Valida deploy/caddy/Caddyfile con la imagen fijada en los dos modos de TLS (acme e internal)
	for mode in acme internal; do \
		docker run --rm \
			-e STREAMHOUSE_DOMAIN=streamhouse.example.test \
			-e ACME_EMAIL=ops@streamhouse.example.test \
			-e STREAMHOUSE_TLS_MODE="$$mode" \
			-v "$(CURDIR)/deploy/caddy/Caddyfile:/etc/caddy/Caddyfile:ro" \
			$(CADDY_IMAGE) caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile; \
	done

tf-init: ## Inicializa infra/terraform verificando .terraform.lock.hcl
	$(TF_RUN) init -lockfile=readonly

tf-lock: ## Regenera infra/terraform/.terraform.lock.hcl para linux_amd64, linux_arm64 y darwin_arm64
	$(TF_RUN) providers lock -platform=linux_amd64 -platform=linux_arm64 -platform=darwin_arm64

tf-fmt: ## Comprueba el formato de todos los ficheros de infra/terraform
	$(TF_RUN) fmt -check -recursive

tf-validate: ## Valida infra/terraform sin backend ni credenciales de Hetzner
	$(TF_RUN) init -backend=false -lockfile=readonly -input=false
	$(TF_RUN) validate

tf-plan: ## Calcula el plan de Terraform (requiere HCLOUD_TOKEN exportado en tu shell)
	docker run --rm -u "$$(id -u):$$(id -g)" -e HOME=/tmp -e HCLOUD_TOKEN \
		-v "$$HOME/.ssh:/tmp/.ssh:ro" -v "$(CURDIR):/work" -w /work \
		$(TERRAFORM_IMAGE) -chdir=infra/terraform plan $(TF_ARGS)

tf-apply: ## Aplica los cambios de Terraform en Hetzner (requiere HCLOUD_TOKEN exportado en tu shell)
	docker run --rm -it -u "$$(id -u):$$(id -g)" -e HOME=/tmp -e HCLOUD_TOKEN \
		-v "$$HOME/.ssh:/tmp/.ssh:ro" -v "$(CURDIR):/work" -w /work \
		$(TERRAFORM_IMAGE) -chdir=infra/terraform apply $(TF_ARGS)

tf-output: ## Muestra las salidas del estado local de Terraform (IP, SSH y registros DNS)
	$(TF_RUN) output $(TF_ARGS)

cloud-init-check: ## Renderiza cloud-init sin proveedores y valida el esquema en Ubuntu 24.04
	@tmp="$$(mktemp -d)" && trap 'rm -rf "$$tmp"' EXIT && \
		docker run --rm --network none -u "$$(id -u):$$(id -g)" -e HOME=/tmp \
			-v "$(CURDIR):/work" -v "$$tmp:/out" -w /work \
			$(TERRAFORM_IMAGE) -chdir=infra/terraform/render init -backend=false -input=false >/dev/null && \
		docker run --rm --network none -u "$$(id -u):$$(id -g)" -e HOME=/tmp \
			-v "$(CURDIR):/work" -v "$$tmp:/out" -w /work \
			$(TERRAFORM_IMAGE) -chdir=infra/terraform/render apply -auto-approve -input=false -state=/out/terraform.tfstate >/dev/null && \
		docker run --rm --network none -u "$$(id -u):$$(id -g)" -e HOME=/tmp \
			-v "$(CURDIR):/work" -v "$$tmp:/out" -w /work \
			$(TERRAFORM_IMAGE) -chdir=infra/terraform/render output -state=/out/terraform.tfstate -raw user_data > "$$tmp/cloud-init.yaml" && \
		chmod 644 "$$tmp/cloud-init.yaml" && \
		docker run --rm -v "$$tmp/cloud-init.yaml:/tmp/cloud-init.yaml:ro" \
			$(CLOUD_INIT_IMAGE) sh -eu -c 'export DEBIAN_FRONTEND=noninteractive; apt-get update -qq && apt-get install -y -qq --no-install-recommends cloud-init >/dev/null && cloud-init schema --config-file /tmp/cloud-init.yaml --annotate'

docs-check: ## Comprueba enlaces, anclas, fuentes de cifras medidas, frases caducadas y posibles secretos en la documentación
	python3 scripts/check_docs.py

repo-checks: hadolint prod-config caddy-validate tf-fmt tf-validate cloud-init-check docs-check ## Comprobaciones de ficheros: hadolint, actionlint, shellcheck, compose, Caddyfile, Terraform, cloud-init y documentación (gitleaks corre en pre-commit)
	$(UV) tool run --from 'actionlint-py==1.7.12.25' --with 'shellcheck-py==0.11.0.1' actionlint -no-color
	$(UV) tool run --from 'shellcheck-py==0.11.0.1' shellcheck -x -S warning scripts/*.sh deploy/caddy/*.sh deploy/seaweedfs/*.sh deploy/postgres/init/*.sh deploy/ssh/*.sh deploy/scripts/*.sh docker/spark/*.sh docker/airflow/*.sh
	$(COMPOSE_DUMMY_ENV) $(COMPOSE) --profile '*' config -q

ci: lint typecheck test test-dags dbt-test audit repo-checks ## Lo que comprueba el CI (aquí la auditoría bloquea; en el CI solo avisa)

clean: ## Borra cachés y artefactos locales
	rm -rf .pytest_cache .mypy_cache .ruff_cache .hypothesis htmlcov .coverage coverage.xml dist build

env: ## Crea .env con secretos aleatorios a partir de .env.example (no sobrescribe uno existente)
	./scripts/gen-env.sh

env-prod: ## Crea un .env de producción fuera del repositorio (PROD_ENV, DOMAIN, ACME_EMAIL) con permisos 600
	./scripts/gen-env.sh --production --out "$(PROD_ENV)" \
		$(if $(DOMAIN),--domain "$(DOMAIN)",) \
		$(if $(ACME_EMAIL),--acme-email "$(ACME_EMAIL)",)

deploy-bootstrap: ## Sube PROD_ENV a /opt/streamhouse/.env e inicia sesión en GHCR en DEPLOY_HOST (GHCR_USER)
	@test -n "$(DEPLOY_HOST)" || { echo "uso: make deploy-bootstrap DEPLOY_HOST=<ip> [PROD_ENV=...] [GHCR_USER=...]" >&2; exit 2; }
	./deploy/scripts/bootstrap.sh "$(DEPLOY_HOST)" "$(PROD_ENV)" "$(GHCR_USER)"

deploy-env: ## Sube únicamente PROD_ENV a /opt/streamhouse/.env en DEPLOY_HOST (sin repetir el login en GHCR)
	@test -n "$(DEPLOY_HOST)" || { echo "uso: make deploy-env DEPLOY_HOST=<ip> [PROD_ENV=...]" >&2; exit 2; }
	./deploy/scripts/bootstrap.sh --env-only "$(DEPLOY_HOST)" "$(PROD_ENV)"

deploy-sync: ## Sincroniza el paquete de DEPLOY_TAG=vX.Y.Z e IMAGES=<images.env> en DEPLOY_HOST a través del guardián SSH
	@test -n "$(DEPLOY_HOST)" -a -n "$(DEPLOY_TAG)" -a -n "$(IMAGES)" || { echo "uso: make deploy-sync DEPLOY_HOST=<ip> DEPLOY_TAG=vX.Y.Z IMAGES=<images.env>" >&2; exit 2; }
	./deploy/scripts/sync.sh "$(DEPLOY_HOST)" "$(DEPLOY_TAG)" "$(IMAGES)"

deploy-run: ## Ejecuta el despliegue de DEPLOY_TAG=vX.Y.Z en DEPLOY_HOST a través del guardián SSH
	@test -n "$(DEPLOY_HOST)" -a -n "$(DEPLOY_TAG)" || { echo "uso: make deploy-run DEPLOY_HOST=<ip> DEPLOY_TAG=vX.Y.Z" >&2; exit 2; }
	ssh $(SSH_OPTS) "deploy@$(DEPLOY_HOST)" "/usr/local/lib/streamhouse/ssh-gate deploy $(DEPLOY_TAG)"

deploy-status: ## Consulta el estado operativo en DEPLOY_HOST a través del guardián SSH
	@test -n "$(DEPLOY_HOST)" || { echo "uso: make deploy-status DEPLOY_HOST=<ip>" >&2; exit 2; }
	ssh $(SSH_OPTS) "deploy@$(DEPLOY_HOST)" "/usr/local/lib/streamhouse/ssh-gate status"

deploy-check: ## Verifica desde fuera los cuatro nombres HTTPS de DOMAIN, cabeceras, certificados y (con EXPORT_KEY_ENV) una descarga firmada
	@test -n "$(DOMAIN)" || { echo "uso: make deploy-check DOMAIN=<dominio> [VERSION=X.Y.Z] [EXPORT_KEY_ENV=NOMBRE]" >&2; exit 2; }
	python3 scripts/deploy_check.py --domain "$(DOMAIN)" \
		$(if $(filter-out dev,$(VERSION)),--expect-version "$(VERSION)",) \
		$(if $(EXPORT_KEY_ENV),--export-key-env "$(EXPORT_KEY_ENV)",)

deploy-check-e2e: ## Ejecuta deploy-check contra el stack de producción aislado en loopback ($(E2E_DOMAIN))
	python3 scripts/deploy_check.py --domain $(E2E_DOMAIN) --connect 127.0.0.1:$(E2E_PORT) --ca $(E2E_SCRATCH)/caddy-root.crt --min-cert-days 0 $(if $(filter-out dev,$(VERSION)),--expect-version "$(VERSION)",) $(if $(EXPORT_KEY_ENV),--export-key-env "$(EXPORT_KEY_ENV)",)

server-check: ## Comprueba por SSH el endurecimiento de DEPLOY_HOST tras el aprovisionamiento con cloud-init
	@test -n "$(DEPLOY_HOST)" || { echo "uso: make server-check DEPLOY_HOST=<ip>" >&2; exit 2; }
	./deploy/scripts/server-check.sh "$(DEPLOY_HOST)"

release-check: ## Comprueba que pyproject.toml, uv.lock, docs/openapi.json y CHANGELOG.md coinciden con TAG=vX.Y.Z
	python3 scripts/release.py check --tag $(TAG)

release-notes: ## Imprime en Markdown las notas de TAG=vX.Y.Z extraídas de CHANGELOG.md
	python3 scripts/release.py notes --tag $(TAG)

release-prepare: ## Prepara VERSION=X.Y.Z en CHANGELOG.md (y actualiza versión si cambia; opcional DATE=AAAA-MM-DD)
	$(UV) run python scripts/release.py prepare --version $(VERSION) $(if $(DATE),--date $(DATE))

up: ## Levanta los perfiles de COMPOSE_PROFILES (por defecto core) y espera a que estén listos
	$(COMPOSE) up -d --remove-orphans
	./scripts/wait-for-stack.sh

down: ## Para todos los servicios conservando los volúmenes
	$(COMPOSE) --profile '*' down --remove-orphans

down-volumes: ## Para todos los servicios y BORRA sus volúmenes (Kafka, S3 y Postgres)
	$(COMPOSE) --profile '*' down --remove-orphans --volumes

ps: ## Estado de los servicios
	$(COMPOSE) --profile '*' ps -a

logs: ## Sigue los logs; SERVICE=<nombre> para uno solo
	$(COMPOSE) --profile '*' logs -f --tail=100 $(SERVICE)

streaming-logs: ## Sigue los logs del driver de streaming (perfil streaming), sea cual sea COMPOSE_PROFILES
	$(COMPOSE) --profile '*' logs -f --tail=100 streaming

airflow-logs: ## Sigue los logs de los componentes de Airflow (perfil orchestration), sea cual sea COMPOSE_PROFILES
	$(COMPOSE) --profile '*' logs -f --tail=100 airflow-init airflow-apiserver airflow-scheduler airflow-dag-processor

docker-build: ## Construye la imagen de la aplicación ($(IMAGE_PREFIX)-app:$(TAG))
	. docker/versions.env && docker build \
		--build-arg "PYTHON_IMAGE_DIGEST=$$PYTHON_IMAGE_DIGEST" \
		--build-arg "UV_VERSION=$$UV_VERSION" --build-arg "UV_IMAGE_DIGEST=$$UV_IMAGE_DIGEST" \
		--build-arg "VERSION=$(VERSION)" --build-arg "REVISION=$(REVISION)" \
		-t $(IMAGE_PREFIX)-app:$(TAG) .

# Los argumentos salen de docker/versions.env (fuente: src/streamhouse/streaming/versions.py).
docker-build-spark: ## Construye la imagen de Spark ($(IMAGE_PREFIX)-spark:$(TAG)): master, worker y driver
	. docker/versions.env && docker build -f docker/spark/Dockerfile \
		--build-arg "SPARK_IMAGE_TAG=$$SPARK_IMAGE_TAG" --build-arg "SPARK_IMAGE_DIGEST=$$SPARK_IMAGE_DIGEST" \
		--build-arg "UV_VERSION=$$UV_VERSION" --build-arg "UV_IMAGE_DIGEST=$$UV_IMAGE_DIGEST" \
		--build-arg "VERSION=$(VERSION)" --build-arg "REVISION=$(REVISION)" \
		-t $(IMAGE_PREFIX)-spark:$(TAG) .

# Los argumentos salen de docker/versions.env (fuentes: src/streamhouse/orchestration/versions.py y,
# para uv y Python, src/streamhouse/streaming/versions.py).
docker-build-airflow: ## Construye la imagen de Airflow con los DAG horneados ($(IMAGE_PREFIX)-airflow:$(TAG))
	. docker/versions.env && docker build -f docker/airflow/Dockerfile \
		--build-arg "AIRFLOW_IMAGE_TAG=$$AIRFLOW_IMAGE_TAG" --build-arg "AIRFLOW_IMAGE_DIGEST=$$AIRFLOW_IMAGE_DIGEST" \
		--build-arg "AIRFLOW_CONSTRAINTS_SHA256=$$AIRFLOW_CONSTRAINTS_SHA256" \
		--build-arg "AIRFLOW_VERSION=$$AIRFLOW_VERSION" \
		--build-arg "AIRFLOW_PROVIDERS_DOCKER_VERSION=$$AIRFLOW_PROVIDERS_DOCKER_VERSION" \
		--build-arg "AIRFLOW_PROVIDERS_POSTGRES_VERSION=$$AIRFLOW_PROVIDERS_POSTGRES_VERSION" \
		--build-arg "UV_VERSION=$$UV_VERSION" --build-arg "UV_IMAGE_DIGEST=$$UV_IMAGE_DIGEST" \
		--build-arg "PYTHON_IMAGE_DIGEST=$$PYTHON_IMAGE_DIGEST" \
		--build-arg "VERSION=$(VERSION)" --build-arg "REVISION=$(REVISION)" \
		-t $(IMAGE_PREFIX)-airflow:$(TAG) .

image-smoke: ## Comprueba que la imagen propia ($(IMAGE_PREFIX)-$(IMAGE):$(TAG)) arranca sin servicios externos
	$(if $(filter-out app spark airflow,$(IMAGE))$(if $(strip $(IMAGE)),,missing),$(error Uso: make image-smoke IMAGE=app|spark|airflow [TAG=...]))
ifeq ($(IMAGE),app)
	docker run --rm $(IMAGE_PREFIX)-app:$(TAG) --version
	docker run --rm $(IMAGE_PREFIX)-app:$(TAG) api openapi --out /tmp/openapi.json
endif
ifeq ($(IMAGE),spark)
	docker run --rm $(IMAGE_PREFIX)-spark:$(TAG) driver --version
	docker run --rm --entrypoint /opt/spark/bin/spark-submit $(IMAGE_PREFIX)-spark:$(TAG) --version
endif
ifeq ($(IMAGE),airflow)
	docker run --rm $(IMAGE_PREFIX)-airflow:$(TAG) version
	docker run --rm --entrypoint python $(IMAGE_PREFIX)-airflow:$(TAG) -c "import streamhouse.orchestration.schedules"
endif

image-scan: ## Escanea con Trivy las imágenes propias (SCAN_IMAGES, TAG) y, en modo informe, las de terceros (SCAN_THIRD_PARTY)
	$(if $(filter-out app spark airflow,$(SCAN_IMAGES)),$(error SCAN_IMAGES desconocido: $(filter-out app spark airflow,$(SCAN_IMAGES))))
ifneq ($(filter app,$(SCAN_IMAGES)),)
	$(TRIVY_RUN) --severity HIGH,CRITICAL --exit-code 1 $(IMAGE_PREFIX)-app:$(TAG)
endif
ifneq ($(filter airflow,$(SCAN_IMAGES)),)
	$(TRIVY_RUN) --severity HIGH,CRITICAL --exit-code 1 $(IMAGE_PREFIX)-airflow:$(TAG)
endif
ifneq ($(filter spark,$(SCAN_IMAGES)),)
	$(TRIVY_RUN) --severity HIGH --exit-code 0 $(IMAGE_PREFIX)-spark:$(TAG)
	$(TRIVY_RUN) --severity CRITICAL --exit-code 1 $(IMAGE_PREFIX)-spark:$(TAG)
endif
ifeq ($(SCAN_THIRD_PARTY),yes)
	for img in $$($(UV) run python -c "import pathlib, yaml; yaml.SafeLoader.add_multi_constructor('!', lambda l, s, n: None); files = [pathlib.Path(p) for p in ('compose.yaml', 'compose.prod.yaml') if pathlib.Path(p).is_file()]; imgs = sorted({svc['image'] for f in files for svc in yaml.safe_load(f.read_text()).get('services', {}).values() if 'image' in svc and not str(svc['image']).startswith('\$${')}); print(' '.join(imgs))"); do $(TRIVY_RUN) --severity HIGH,CRITICAL --exit-code 0 "$$img"; done
endif

image-digests: ## Imprime tag -> digest actual en el registro de cada imagen fijada, sin modificar ficheros
	@. docker/versions.env && for ref in \
		"python:3.12-slim-bookworm" \
		"ghcr.io/astral-sh/uv:$$UV_VERSION" \
		"apache/spark:$$SPARK_IMAGE_TAG" \
		"apache/airflow:$$AIRFLOW_IMAGE_TAG" \
		"tecnativa/docker-socket-proxy:$$DOCKER_SOCKET_PROXY_TAG" \
		"moby/buildkit:v0.34.2" \
		"docker/buildkit-syft-scanner:1.12.1" \
		"registry:3.1.2" \
		$$($(UV) run python -c "import pathlib, yaml; yaml.SafeLoader.add_multi_constructor('!', lambda l, s, n: None); files = [pathlib.Path(p) for p in ('compose.yaml', 'compose.prod.yaml') if pathlib.Path(p).is_file()]; refs = sorted({str(svc['image']).split('@', 1)[0] for f in files for svc in yaml.safe_load(f.read_text()).get('services', {}).values() if 'image' in svc and not str(svc['image']).startswith('\$${')}); print(' '.join(refs))"); \
	do \
		digest=$$(docker buildx imagetools inspect --format '{{json .Manifest.Digest}}' "$$ref" | tr -d '"'); \
		printf '%-52s -> %s\n' "$$ref" "$$digest"; \
	done | sort -u

hadolint: ## Comprueba los tres Dockerfile (aplicación, Spark y Airflow) con hadolint (requiere Docker)
	docker run --rm -i $(HADOLINT_IMAGE) < Dockerfile
	docker run --rm -i $(HADOLINT_IMAGE) < docker/spark/Dockerfile
	docker run --rm -i $(HADOLINT_IMAGE) < docker/airflow/Dockerfile

topics: ## Crea los topics de Kafka desde el host (lee .env; requiere make up)
	$(UV) run streamhouse topics init

produce: ## Simula la red en tiempo real desde el host hasta Ctrl+C; RATE=<eventos/s>, manifiesto en ./manifests y tablas de referencia en ./reference
	$(UV) run streamhouse produce --rate $(RATE) --faults config/faults.yaml --manifest manifests

lakehouse-show: ## Tablas del lakehouse con filas y versión (DuckDB; lee .env; requiere make up)
	$(UV) run streamhouse lakehouse show

# Spark local[2] como los tests unitarios (Java 17 o 21); el directorio va a git y los tests comparan una regeneración con él.
lakehouse-fixtures: ## Regenera tests/fixtures/lakehouse: tablas Delta y de referencia pequeñas para dbt --target ci y los tests de GX
	$(UV) run python scripts/lakehouse_fixtures.py --out tests/fixtures/lakehouse

# dbt en el proceso de la CLI, con DuckDB: --target ci lee tests/fixtures/lakehouse y escribe en target/gold; sin S3.
dbt-test: ## dbt build --target ci sobre los fixtures del lakehouse: modelos y tests de Gold (sin stack)
	$(UV) run streamhouse gold build --target ci

gold-build: ## dbt build --target prod: Gold desde el lakehouse de S3 a s3://<lakehouse>/gold (lee .env; requiere make up)
	$(UV) run streamhouse gold build --target prod

# Día (UTC, AAAA-MM-DD) de `make gx-validate` y `make art10-report`; el DAG diario valida el de ayer.
DATE ?=

gx-validate: ## Great Expectations sobre las cuatro capas de DATE=<AAAA-MM-DD> (lee .env; requiere make up); sale con 1 si falla una expectativa crítica
	@test -n "$(DATE)" || { echo "uso: make gx-validate DATE=AAAA-MM-DD" >&2; exit 2; }
	$(UV) run streamhouse quality validate --layer all --date $(DATE)

art10-report: ## Informe del Art. 10 de DATE=<AAAA-MM-DD> frente a los 7 días anteriores en s3://<quality>/art10/ (lee .env; requiere make up)
	@test -n "$(DATE)" || { echo "uso: make art10-report DATE=AAAA-MM-DD" >&2; exit 2; }
	$(UV) run streamhouse quality art10-report --date $(DATE)

# Plano de control del driver (perfil streaming): una operación a la vez; responde 409 si ya hay otra en curso.
optimize: ## OPTIMIZE de las tablas (Z-order donde toca; charging_sessions solo antes de hoy) en el driver de streaming
	$(UV) run streamhouse streaming control optimize

compact: ## Compacta sin Z-order los ficheros pequeños de las particiones de ayer y hoy (y la NULL de sesiones) en el driver de streaming
	$(UV) run streamhouse streaming control compact

vacuum: ## VACUUM de las tablas conservando 7 días de historia, en el driver de streaming
	$(UV) run streamhouse streaming control vacuum

retention: ## Borra las particiones de Bronze y de cuarentena más antiguas que su retención, en el driver de streaming
	$(UV) run streamhouse streaming control retention

backfill: ## Rellena Silver con los eventos tardíos de las últimas HOURS=<horas> (24) de Bronze, en el driver de streaming
	$(UV) run streamhouse streaming control backfill --hours $(HOURS)

streaming-health: ## Salud de cada query del driver de streaming y último mantenimiento (sale con 1 si alguna no está sana)
	$(UV) run streamhouse streaming control health

streaming-metrics: ## Métricas Prometheus (/metrics) del driver de streaming
	$(UV) run streamhouse streaming control metrics

# Proyecto de compose aislado (streamhouse-chaos), volúmenes nuevos y sin puertos en el host: no toca el stack local.
chaos: docker-build docker-build-spark ## Caos reproducible: tumba worker, driver y broker, rellena y reconcilia (unos 12 min; informe en chaos-report.json)
	$(UV) run python scripts/chaos.py $(CHAOS_ARGS)

chaos-store: docker-build docker-build-spark ## Caos del almacén S3: detiene objectstore 60 s bajo carga, verifica reintentos del productor y reconcilia (informe en chaos-store-report.json)
	$(UV) run python scripts/chaos.py --seed $(SEED) --minutes $(STORE_MINUTES) --env-file $(ENV_FILE) --scenario store --project streamhouse-chaos-store --report chaos-store-report.json

# Proyecto aislado (streamhouse-perf), uno nuevo por tasa; informes JSON en perf/ (fuera de git).
perf: docker-build docker-build-spark ## Rendimiento a PERF_RATES ev/s durante MINUTES (unos 12 min por tasa); SOAK=<min> añade la de resistencia
	$(UV) run python scripts/perf.py $(PERF_ARGS)

# Proyecto aislado (streamhouse-perf-day) con las imágenes ya construidas: no construye nada. Unas 3 h 30 min,
# empezando antes de las 19:50 UTC (si no, sale con 2), y la máquina sin otra suite ni otro stack.
perf-day: ## Un día simulado: 500 ev/s durante 190 min, una compactación por hora desde el minuto 60, la API medida cada 5 min, la memoria de cada contenedor y dos pasadas nocturnas al final (IMAGE_TAG del entorno; informe en perf/perf-day.json). Hoy sale con 1: el backfill de 4 h del final muere por memoria del ejecutor (docs/performance.md, «El resultado: salida 1»)
	$(UV) run python scripts/perf.py --day --env-file $(ENV_FILE)

chaos-plan: ## Imprime el guion de `make chaos` (instantes de cada caída y comandos) sin ejecutar nada
	$(UV) run python scripts/chaos.py $(CHAOS_ARGS) --plan

smoke: ## Comprueba que Kafka, el almacén S3 y Postgres responden (lee .env; requiere make up)
	$(UV) run streamhouse ops smoke

# API de portabilidad desde el host, contra el Postgres y el almacén de `make up` (perfil core). Con el perfil
# serving levantado, el contenedor `api` ya ocupa 127.0.0.1:8000 y `api-migrate` ya migró la base.
api-serve: ## Sirve la API en 127.0.0.1:8000 desde el host, un solo proceso (lee .env; requiere make up)
	$(UV) run streamhouse api serve

api-migrate: ## Lleva la base de la API a la última revisión de sus migraciones (lee .env; requiere make up)
	$(UV) run streamhouse api migrate

api-audit-verify: ## Recorre la cadena de auditoría de la API y la compara con su ancla; sale con 1 si se rompe o no cuadra (lee .env; requiere make up)
	$(UV) run streamhouse api audit verify

api-keys: ## Crea las claves de demostración (holder del conductor con más sesiones, third_party y operator) y las imprime una vez (lee .env; requiere make up)
	$(UV) run streamhouse api keys demo

export-run: ## Escribe a mano hasta 10 exportaciones pendientes, sin esperar al trabajador de la API (lee .env; requiere make up)
	$(UV) run streamhouse api exports run

api-sweep: ## Barre una vez: caducidades, exportaciones abandonadas, ficheros de las caducadas y fallidas y ancla de la auditoría (lee .env; requiere make up)
	$(UV) run streamhouse api sweep

# Cuadro de mando desde el host, contra el almacén de `make up` (perfil core). Para llegar a la API y al plano de
# control tal como los ve el host: STREAMHOUSE_DASHBOARD_API_URL=http://localhost:8000 en .env y, en el entorno (su
# cliente no lee .env), STREAMHOUSE_ORCHESTRATION_CONTROL_URL=http://localhost:8090 y el token de solo lectura. Con el
# perfil serving levantado, el contenedor `dashboard` ya ocupa 127.0.0.1:8501.
dashboard: ## Sirve el cuadro de mando en 127.0.0.1:8501 desde el host (lee .env; requiere make up)
	$(UV) run streamhouse dashboard serve

# Paridad local y Databricks Free Edition.
SOURCE ?= fixtures
FROM ?=
TO ?=
SAMPLE_ID ?=
PARITY_DIR ?= target/parity
TARGET ?= dev
CATALOG ?= workspace
RUN_URL ?=
DATABRICKS_CLI ?= $(CURDIR)/.tools/bin/databricks

dab-cli: ## Instala el Databricks CLI fijado por SHA-256 en .tools/bin/databricks
	./scripts/install-databricks-cli.sh

dab-sample: ## Exporta una muestra de paridad (SOURCE=fixtures|lakehouse [FROM=... TO=...]) en target/parity/<sample_id>/
	@$(UV) run streamhouse parity sample --source "$(SOURCE)" --out "$(PARITY_DIR)" \
		$(if $(FROM),--from "$(FROM)",) $(if $(TO),--to "$(TO)",)

dab-expected: ## Calcula expected.json en local (Spark + dbt-duckdb) para SAMPLE_ID=<id>
	@test -n "$(SAMPLE_ID)" || { echo "uso: make dab-expected SAMPLE_ID=<id>" >&2; exit 2; }
	$(UV) run streamhouse parity expected --sample "$(PARITY_DIR)/$(SAMPLE_ID)"

dab-validate: ## Valida databricks/databricks.yml para TARGET=dev|free
	cd databricks && "$(DATABRICKS_CLI)" bundle validate -t "$(TARGET)"

dab-deploy: ## Despliega el bundle y el wheel en Databricks para TARGET=dev|free
	cd databricks && "$(DATABRICKS_CLI)" bundle deploy -t "$(TARGET)"

dab-upload: ## Sube silver/, reference/, manifest.json y expected.json al volume de Unity Catalog de TARGET=dev|free
	@test -n "$(SAMPLE_ID)" || { echo "uso: make dab-upload SAMPLE_ID=<id> [TARGET=dev|free]" >&2; exit 2; }
	@set -euo pipefail; \
	schema="$$(cd databricks && "$(DATABRICKS_CLI)" bundle summary -t "$(TARGET)" -o json | $(UV) run python -c "import json, sys; print(json.load(sys.stdin)['resources']['schemas']['sample']['name'])")"; \
	dest="dbfs:/Volumes/$(CATALOG)/$${schema}/samples/$(SAMPLE_ID)"; \
	"$(DATABRICKS_CLI)" fs cp -r --overwrite "$(PARITY_DIR)/$(SAMPLE_ID)/silver" "$${dest}/silver"; \
	"$(DATABRICKS_CLI)" fs cp -r --overwrite "$(PARITY_DIR)/$(SAMPLE_ID)/reference" "$${dest}/reference"; \
	"$(DATABRICKS_CLI)" fs cp --overwrite "$(PARITY_DIR)/$(SAMPLE_ID)/manifest.json" "$${dest}/manifest.json"; \
	"$(DATABRICKS_CLI)" fs cp --overwrite "$(PARITY_DIR)/$(SAMPLE_ID)/expected.json" "$${dest}/expected.json"

dab-run: ## Ejecuta el job streamhouse_parity en Databricks para SAMPLE_ID=<id> y TARGET=dev|free
	@test -n "$(SAMPLE_ID)" || { echo "uso: make dab-run SAMPLE_ID=<id> [TARGET=dev|free]" >&2; exit 2; }
	cd databricks && "$(DATABRICKS_CLI)" bundle run -t "$(TARGET)" streamhouse_parity --params "sample_id=$(SAMPLE_ID)"

dab-parity: ## Descarga results/parity.json del volume y actualiza la tabla de paridad en docs/databricks.md
	@test -n "$(SAMPLE_ID)" || { echo "uso: make dab-parity SAMPLE_ID=<id> [TARGET=dev|free] [RUN_URL=...]" >&2; exit 2; }
	@set -euo pipefail; \
	schema="$$(cd databricks && "$(DATABRICKS_CLI)" bundle summary -t "$(TARGET)" -o json | $(UV) run python -c "import json, sys; print(json.load(sys.stdin)['resources']['schemas']['sample']['name'])")"; \
	mkdir -p "$(PARITY_DIR)/$(SAMPLE_ID)/results"; \
	"$(DATABRICKS_CLI)" fs cp --overwrite "dbfs:/Volumes/$(CATALOG)/$${schema}/samples/$(SAMPLE_ID)/results/parity.json" "$(PARITY_DIR)/$(SAMPLE_ID)/results/parity.json"; \
	$(UV) run streamhouse parity report \
		--parity "$(PARITY_DIR)/$(SAMPLE_ID)/results/parity.json" \
		--manifest "$(PARITY_DIR)/$(SAMPLE_ID)/manifest.json" \
		--doc docs/databricks.md \
		$(if $(RUN_URL),--run-url "$(RUN_URL)",)

dab-destroy: ## Destruye los recursos desplegados por el bundle en TARGET=dev|free
	cd databricks && "$(DATABRICKS_CLI)" bundle destroy -t "$(TARGET)" --auto-approve

# PySpark, delta-spark y DuckDB vienen con el extra `streaming` (fase 2); `--with` los fija a las versiones
# con las que se midió esta prueba (DuckDB 1.5.5; el extra pide 1.5.6 o posterior). La primera ejecución
# descarga PySpark, los jars de Maven y las extensiones de DuckDB.
s3-compat: ## PoC de compatibilidad S3 (Spark/S3A + Delta, DuckDB, URL firmada); requiere make up y Java 17 o 21
	$(UV) run --all-extras --locked --with pyspark==4.1.4 --with delta-spark==4.4.1 --with duckdb==1.5.5 \
		python scripts/poc/s3_compat_check.py
